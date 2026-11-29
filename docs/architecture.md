# Architecture — Database Transaction Engine

```
begin() ─(lock)─► snapshot = global_ts, register active snapshot
tx.get(k) ─► local write set ─► chains[k] = (versions, commit_ts list): newest ts ≤ snapshot (bisect) ─► tombstone ⇒ None
tx.put/delete ─► local write set (bounded)                       tx.scan(lo, hi) ─► sorted keys ∪ local writes
commit() ─(commit lock)─► for each written key: latest_ts > snapshot ⇒ WriteConflict (first committer wins)
         [serializable] any read key or scanned-range key changed since snapshot ⇒ SerializationFailure
         ─► ts = global_ts + 1 ─► WAL: u32 len | u32 crc32 | {ts, tx, ops} ─► fsync ─► install versions ─► global_ts = ts
recovery ─► replay complete frames in ts order; truncate an incomplete tail; complete bad CRC / out-of-order ts ⇒ CorruptWAL
gc() ─(lock)─► floor = oldest active snapshot (or global_ts); per key keep newest ≤ floor + newer; drop tombstoned chains
               when no snapshots are active (atomic pair swap so lock-free readers stay consistent)
```
* Read-only transactions commit without allocating a timestamp.
* A WAL write error marks the DB failed (fail closed) — restart to recover.
* Schedules in `examples/*.json` are interleaved deterministically in file order (`mvcc scenario`).

| anomaly | snapshot | serializable (coarse) |
|---|---|---|
| dirty read / partial commit | prevented | prevented |
| lost update (same key) | prevented (FCW) | prevented |
| non-repeatable read | prevented | prevented |
| write skew | **allowed** | prevented |
| phantom (range) | stable snapshot; writer commits | writer aborts if range changed |
