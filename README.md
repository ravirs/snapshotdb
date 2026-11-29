# 13 · Database Transaction Engine

A miniature **multiversion** key/value database: snapshot isolation with first-committer-wins write-write conflict
detection, one atomic checksummed WAL frame per transaction (fsync before ack), crash recovery, safe version GC
bounded by the oldest active snapshot, snapshot range scans, and an optional coarse **serializable** mode that
prevents the write-skew anomaly SI allows. PRD: `claudeprojects/13_database_transaction_engine.pdf`.

## Quickstart
```bash
cd projects/13-mvcc-transactions
PYTHONPATH=src python -m mvccdb demo
PYTHONPATH=src python -m mvccdb scenario --file examples/write-skew.json --isolation snapshot
PYTHONPATH=src python -m mvccdb scenario --file examples/write-skew.json --isolation serializable
python -m pytest -q && python benchmarks/bench.py --quick
```

## Requirement status
| Req | Pri | Status | Evidence |
|---|---|---|---|
| FR-01 snapshot begin, read-your-writes, repeatable reads | P0 | ✅ pass | T01 |
| FR-02 version chains, visibility, tombstones | P0 | ✅ pass | T01, T05 |
| FR-03 FCW validation, atomic publish, rollback | P0 | ✅ pass | T02 (threads + barrier), T03 |
| FR-04 checksummed WAL, fsync, recovery | P0 | ✅ pass | T04 (kill -9 after fsync) |
| FR-05 GC, range scans, coarse serializable | P1 | ✅ pass | T05, T03 |

## Benchmark
`benchmarks/bench.py`: 1/5/20 keys per transaction, 1/4/8 threads, uniform vs 80% hot keys, 90% vs 50% reads, SI vs
serializable on the identical workload, plus a labeled fsync run. Reports TPS, conflict rate, commit/read latency,
WAL bytes, versions per key, GC reclamation and lock waits. No universal TPS target (fsync dominates; GIL limits threads).

## Limitations
Single process, one commit lock, no SQL, distributed transactions, secondary indexes or deadlock detection; the
serializable option is not SSI. See [docs/architecture.md](docs/architecture.md).
