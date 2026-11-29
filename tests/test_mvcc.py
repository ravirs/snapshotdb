"""Acceptance tests T01-T05 (PRD 13)."""
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from mvccdb import DB, CorruptWAL, SerializationFailure, TxError, WriteConflict, run_schedule
from mvccdb.scenario import load

SRC = str(Path(__file__).resolve().parents[1] / "src")
EX = Path(__file__).resolve().parents[1] / "examples"


def seed(db, **kv):
    with db.begin() as t:
        for k, v in kv.items():
            t.put(k, v)


def test_t01_repeatable_read_own_writes_invisible_uncommitted_and_rollback():
    db = DB()
    seed(db, x=1)
    r = db.begin()
    assert r.get("x") == 1
    w = db.begin()
    w.put("x", 2)
    w.put("y", "new")
    assert w.get("x") == 2 and w.get("y") == "new"           # read-your-writes
    assert db.begin().get("x") == 1 and db.begin().get("y") is None   # uncommitted invisible
    w.commit()
    assert r.get("x") == 1 and r.get("y") is None             # repeatable snapshot reads
    assert db.begin().get("x") == 2
    rb = db.begin()
    rb.put("x", 99)
    rb.delete("y")
    rb.rollback()
    t = db.begin()
    assert (t.get("x"), t.get("y")) == (2, "new")             # rollback leaves no changes
    with pytest.raises(TxError):
        rb.put("x", 1)


def test_t02_concurrent_same_key_one_wins_disjoint_both_commit():
    for keys, expect_conflicts in ((["hot", "hot"], 1), (["a", "b"], 0)):
        db = DB()
        seed(db, hot=0, a=0, b=0)
        txs = [db.begin() for _ in range(2)]
        for t, k in zip(txs, keys):
            t.put(k, t.id)
        barrier, results = threading.Barrier(2), []

        def go(t):
            barrier.wait()
            try:
                results.append(("ok", t.commit()))
            except WriteConflict:
                results.append(("conflict", None))
        th = [threading.Thread(target=go, args=(t,)) for t in txs]
        for x in th:
            x.start()
        for x in th:
            x.join()
        assert sum(1 for r, _ in results if r == "conflict") == expect_conflicts
        assert db.stats.aborts_ww == expect_conflicts


def test_t03_write_skew_allowed_under_si_prevented_by_serializable():
    sc = load(EX / "write-skew.json")
    si = DB()
    log = run_schedule(si, sc["steps"], sc["seed"])
    assert all(e["ok"] for e in log)
    t = si.begin()
    assert (t.get("alice"), t.get("bob")) == ("off", "off")   # invariant violated: documented SI anomaly
    ser = DB(isolation="serializable")
    log = run_schedule(ser, sc["steps"], sc["seed"])
    assert [e["ok"] for e in log if e["op"] == "commit"] == [True, False]
    assert "SerializationFailure" in log[-1]["error"]
    t = ser.begin()
    assert "on" in (t.get("alice"), t.get("bob"))


CRASH = """
import sys; sys.path.insert(0, {src!r})
from mvccdb import DB
db = DB({wal!r})
with db.begin() as t:
    t.put('a', 1); t.put('b', 1)
db.crash_point = 'after_wal_fsync'
t = db.begin(); t.put('a', 2); t.put('b', 2); t.delete('c'); t.commit()
"""


def test_t04_crash_after_fsync_recovers_atomically_torn_ignored_corruption_fails(tmp_path):
    wal = tmp_path / "db.wal"
    assert subprocess.run([sys.executable, "-c", CRASH.format(src=SRC, wal=str(wal))]).returncode == 9
    db = DB(wal)
    t = db.begin()
    assert (t.get("a"), t.get("b"), db.global_ts) == (2, 2, 2)   # whole transaction, both keys
    db.close()
    with open(wal, "ab") as fh:
        fh.write(b"\x00\x00\x00\x50\x01\x02partial")            # torn final frame
    db = DB(wal)
    assert db.truncated_bytes == 13 and db.global_ts == 2
    with db.begin() as t2:
        t2.put("a", 3)                                          # still writable after recovery
    db.close()
    raw = bytearray(wal.read_bytes())
    raw[12] ^= 0xFF                                             # corrupt the first complete frame
    wal.write_bytes(bytes(raw))
    with pytest.raises(CorruptWAL):
        DB(wal)


def test_t05_gc_respects_long_reader_and_range_phantoms():
    db = DB()
    seed(db, k="v1")
    reader = db.begin()
    for i in range(2, 6):
        seed(db, k=f"v{i}")
    with db.begin() as t:
        t.delete("k")
    db.gc()
    assert reader.get("k") == "v1"                              # old reader still sees its version
    assert db.versions() == 6
    reader.commit()
    assert db.gc() == 6 and db.versions() == 0 and "k" not in db.keys   # tombstone chain reclaimed
    sc = load(EX / "phantom.json")
    si = run_schedule(DB(), sc["steps"], sc["seed"])
    scans = [e["rows"] for e in si if e["op"] == "scan"]
    assert scans[0] == scans[1] == [["room:101", "booked"]] or scans[0] == scans[1]   # stable under SI
    assert si[-1]["ok"]                                         # SI commits despite the phantom
    ser = run_schedule(DB(isolation="serializable"), sc["steps"], sc["seed"])
    assert not ser[-1]["ok"] and "SerializationFailure" in ser[-1]["error"]   # range change detected
    db = DB(isolation="serializable")
    seed(db, a=1)
    t = db.begin()
    assert t.scan("a", "z") == [("a", 1)]
    t.put("summary", 1)
    other = db.begin()
    other.delete("a")
    other.commit()
    with pytest.raises(SerializationFailure):                   # delete inside scanned range = conflict
        t.commit()
    with pytest.raises(TxError):
        db.begin().put("", 1)
