"""Multiversion key/value store with snapshot isolation (default) or a coarse serializable mode.

* begin(): snapshot = global committed timestamp (registered as active for GC).
* reads: own writes first, then the newest committed version with commit_ts <= snapshot (tombstones = absent).
* commit(): under one commit lock - first-committer-wins write-write check (and, in serializable mode, validation
  of every read key and scanned range); one new commit_ts for all writes; ONE checksummed WAL frame fsynced
  before versions are installed and global_ts is published. Read-only transactions commit without a new ts.
* SI permits write skew on disjoint keys - expected, demonstrated, not a bug. The serializable mode is a simple
  optimistic read/range validation, explicitly NOT production SSI.
"""
from __future__ import annotations

import bisect
import json
import os
import struct
import threading
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path

FRAME = struct.Struct(">II")  # payload length, crc32
TOMBSTONE = object()
MAX_KEY, MAX_VALUE, MAX_TX_OPS = 1024, 65_536, 10_000


class TxError(Exception):
    pass


class WriteConflict(TxError):
    pass


class SerializationFailure(TxError):
    pass


class DBFailed(TxError):
    pass


class CorruptWAL(TxError):
    pass


@dataclass
class Version:
    commit_ts: int
    value: object
    tombstone: bool = False


class Tx:
    def __init__(self, db: "DB", tx_id: int, snapshot: int) -> None:
        self.db, self.id, self.snapshot = db, tx_id, snapshot
        self.status = "active"
        self.writes: dict[str, object] = {}
        self.reads: set[str] = set()
        self.ranges: list[tuple[str | None, str | None]] = []

    def _check(self) -> None:
        if self.status != "active":
            raise TxError(f"transaction {self.id} is {self.status}")

    def get(self, key: str):
        self._check()
        _validate_key(key)
        if key in self.writes:  # read-your-writes
            v = self.writes[key]
            return None if v is TOMBSTONE else v
        self.reads.add(key)
        return self.db._read(key, self.snapshot)

    def put(self, key: str, value) -> None:
        self._check()
        _validate_key(key)
        if len(json.dumps(value)) > MAX_VALUE:
            raise TxError("value too large")
        if len(self.writes) >= MAX_TX_OPS and key not in self.writes:
            raise TxError("transaction too large")
        self.writes[key] = value

    def delete(self, key: str) -> None:
        self._check()
        _validate_key(key)
        self.writes[key] = TOMBSTONE

    def scan(self, lo: str | None = None, hi: str | None = None) -> list[tuple[str, object]]:
        """Snapshot range scan [lo, hi) merged with own writes."""
        self._check()
        self.ranges.append((lo, hi))
        out = dict(self.db._scan(lo, hi, self.snapshot))
        for k, v in self.writes.items():
            if (lo is None or k >= lo) and (hi is None or k < hi):
                if v is TOMBSTONE:
                    out.pop(k, None)
                else:
                    out[k] = v
        return sorted(out.items())

    def commit(self) -> int | None:
        self._check()
        return self.db._commit(self)

    def rollback(self) -> None:
        if self.status == "active":
            self.status = "rolled_back"
            self.db._finish(self)

    def __enter__(self) -> "Tx":
        return self

    def __exit__(self, exc_type, *_) -> None:
        if self.status == "active":
            self.rollback() if exc_type else self.commit()


def _validate_key(key) -> None:
    if not isinstance(key, str) or not 0 < len(key) <= MAX_KEY:
        raise TxError(f"keys must be non-empty strings <= {MAX_KEY} chars")


@dataclass
class Stats:
    commits: int = 0
    read_only_commits: int = 0
    aborts_ww: int = 0
    aborts_serial: int = 0
    rollbacks: int = 0
    wal_bytes: int = 0
    gc_reclaimed: int = 0
    lock_waits: list = field(default_factory=list)


class DB:
    crash_point: str | None = None  # test hook: "after_wal_fsync" -> os._exit before installing versions

    def __init__(self, path: str | Path | None = None, fsync: bool = True, isolation: str = "snapshot") -> None:
        if isolation not in ("snapshot", "serializable"):
            raise TxError("isolation must be snapshot|serializable")
        self.isolation, self.fsync = isolation, fsync
        self.lock = threading.Lock()          # protects metadata + commit validation/publication
        # key -> (versions, commit_ts list). The pair is replaced atomically by GC, so lock-free readers always see
        # a consistent pair; commits only append versions newer than every live snapshot.
        self.chains: dict[str, tuple[list[Version], list[int]]] = {}
        self.keys: list[str] = []             # sorted, for range scans
        self.global_ts = 0
        self.active: dict[int, int] = {}
        self.next_tx = 1
        self.failed = False
        self.stats = Stats()
        self.path = Path(path) if path else None
        self.truncated_bytes = 0
        if self.path:
            self._recover()
            self.wal = open(self.path, "ab")
        else:
            self.wal = None

    # ------------------------------------------------------------------ transactions
    def begin(self) -> Tx:
        with self.lock:
            if self.failed:
                raise DBFailed("database stopped after a WAL error; restart to recover")
            tx = Tx(self, self.next_tx, self.global_ts)
            self.next_tx += 1
            self.active[tx.id] = tx.snapshot
            return tx

    def _finish(self, tx: Tx) -> None:
        with self.lock:
            self.active.pop(tx.id, None)
        if tx.status == "rolled_back":
            self.stats.rollbacks += 1

    def _read(self, key: str, snapshot: int):
        entry = self.chains.get(key)
        if not entry:
            return None
        chain, tss = entry
        i = bisect.bisect_right(tss, snapshot) - 1
        if i < 0:
            return None
        v = chain[i]
        return None if v.tombstone else v.value

    def _latest_ts(self, key: str) -> int:
        entry = self.chains.get(key)
        return entry[1][-1] if entry else 0

    def _scan(self, lo, hi, snapshot):
        i = 0 if lo is None else bisect.bisect_left(self.keys, lo)
        j = len(self.keys) if hi is None else bisect.bisect_left(self.keys, hi)
        for k in self.keys[i:j]:
            v = self._read(k, snapshot)
            if v is not None:
                yield k, v

    def _commit(self, tx: Tx) -> int | None:
        if not tx.writes:  # read-only: consistent snapshot, no timestamp increment
            tx.status = "committed"
            self.stats.read_only_commits += 1
            self._finish(tx)
            return None
        t0 = time.perf_counter()
        with self.lock:
            self.stats.lock_waits.append(time.perf_counter() - t0)
            try:
                if self.failed:
                    raise DBFailed("database stopped after a WAL error")
                for k in tx.writes:  # first committer wins
                    if self._latest_ts(k) > tx.snapshot:
                        self.stats.aborts_ww += 1
                        raise WriteConflict(f"tx {tx.id}: key {k!r} was committed after snapshot {tx.snapshot}")
                if self.isolation == "serializable":
                    stale = [k for k in tx.reads if self._latest_ts(k) > tx.snapshot]
                    for lo, hi in tx.ranges:  # conservative phantom check: any change in the range aborts
                        i = 0 if lo is None else bisect.bisect_left(self.keys, lo)
                        j = len(self.keys) if hi is None else bisect.bisect_left(self.keys, hi)
                        stale += [k for k in self.keys[i:j] if self._latest_ts(k) > tx.snapshot]
                    if stale:
                        self.stats.aborts_serial += 1
                        raise SerializationFailure(f"tx {tx.id}: reads {sorted(set(stale))[:5]} changed since snapshot")
                ts = self.global_ts + 1
                ops = [[k, None if v is TOMBSTONE else v, v is TOMBSTONE] for k, v in sorted(tx.writes.items())]
                if self.wal:
                    self._append_wal({"ts": ts, "tx": tx.id, "ops": ops})
                for k, v, tomb in ops:
                    self._install(k, Version(ts, v, tomb))
                self.global_ts = ts  # publish: all versions become visible at once
                tx.status = "committed"
                self.stats.commits += 1
                return ts
            except TxError:
                tx.status = "aborted"
                raise
            finally:
                self.active.pop(tx.id, None)

    def _install(self, key: str, v: Version) -> None:
        if key not in self.chains:
            self.chains[key] = ([], [])
            bisect.insort(self.keys, key)
        chain, tss = self.chains[key]
        chain.append(v)
        tss.append(v.commit_ts)

    # ------------------------------------------------------------------ WAL + recovery
    def _append_wal(self, record: dict) -> None:
        payload = json.dumps(record, separators=(",", ":")).encode()
        frame = FRAME.pack(len(payload), zlib.crc32(payload)) + payload
        try:
            self.wal.write(frame)
            self.wal.flush()
            if self.fsync:
                os.fsync(self.wal.fileno())
        except OSError as exc:
            self.failed = True  # ambiguous durability: stop accepting commits
            raise DBFailed(f"WAL write failed: {exc}") from exc
        self.stats.wal_bytes += len(frame)
        if self.crash_point == "after_wal_fsync":
            os._exit(9)

    def _recover(self) -> None:
        if not self.path.exists():
            return
        data = self.path.read_bytes()
        pos = 0
        while pos < len(data):
            if len(data) - pos < FRAME.size:
                break
            n, crc = FRAME.unpack_from(data, pos)
            if pos + FRAME.size + n > len(data):
                break  # incomplete final frame: discard
            payload = data[pos + FRAME.size:pos + FRAME.size + n]
            if zlib.crc32(payload) != crc:
                raise CorruptWAL(f"{self.path}: corrupt complete frame at byte {pos}")
            rec = json.loads(payload)
            if rec["ts"] != self.global_ts + 1:
                raise CorruptWAL(f"{self.path}: timestamp {rec['ts']} out of order at byte {pos}")
            for k, v, tomb in rec["ops"]:
                self._install(k, Version(rec["ts"], v, tomb))
            self.global_ts = rec["ts"]
            self.next_tx = max(self.next_tx, rec["tx"] + 1)
            pos += FRAME.size + n
        if pos < len(data):
            self.truncated_bytes = len(data) - pos
            with open(self.path, "r+b") as fh:
                fh.truncate(pos)
                os.fsync(fh.fileno())

    # ------------------------------------------------------------------ GC + stats
    def gc(self) -> int:
        """Keep, per key, the newest version <= oldest active snapshot (the floor) plus everything newer. With no
        active snapshots keep only the newest version, and drop keys whose newest version is a tombstone."""
        with self.lock:
            floor = min(self.active.values()) if self.active else self.global_ts
            reclaimed = 0
            for k in list(self.chains):
                chain, tss = self.chains[k]
                i = bisect.bisect_right(tss, floor) - 1
                if i > 0:
                    chain, tss = chain[i:], tss[i:]
                    self.chains[k] = (chain, tss)  # atomic swap; old pair stays valid for in-flight readers
                    reclaimed += i
                if not self.active and chain[-1].tombstone:
                    reclaimed += len(chain)
                    del self.chains[k]
                    self.keys.pop(bisect.bisect_left(self.keys, k))
            self.stats.gc_reclaimed += reclaimed
            return reclaimed

    def versions(self) -> int:
        return sum(len(c) for c, _ in self.chains.values())

    def close(self) -> None:
        if self.wal:
            self.wal.close()
