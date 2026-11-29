<!-- standalone:begin -->
# SnapshotDB

**MVCC transaction engine: snapshot isolation, the write-skew anomaly, a serializable mode.**

[![ci](https://github.com/ravirs/snapshotdb/actions/workflows/ci.yml/badge.svg)](https://github.com/ravirs/snapshotdb/actions/workflows/ci.yml) [![page](https://img.shields.io/badge/page-snapshotdb-2a78d6)](https://ravirs.github.io/snapshotdb/) [![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Concurrent transactions must see consistent data without blocking each other unnecessarily. This multiversion key/value store implements snapshot isolation, first-committer-wins conflicts and an atomic write-ahead log - and shows why snapshot isolation is not serializable.

**Highlights**

- The classic doctors-on-call schedule violates its invariant under snapshot isolation (write skew) and is blocked by the optional serializable mode.
- A process killed after the WAL fsync but before the in-memory publish recovers both keys of the transaction atomically.
- Garbage collection keeps exactly the versions a long-running reader still needs, and reclaims them the moment it finishes.

Project page: https://ravirs.github.io/snapshotdb/ · by [Ravindra Sawant](https://www.linkedin.com/in/ravindra-sawant-7164193/) · [all my work](https://ravirs.github.io/)
<!-- standalone:end -->

## Overview
A miniature **multiversion** key/value database: snapshot isolation with first-committer-wins write-write conflict
detection, one atomic checksummed WAL frame per transaction (fsync before ack), crash recovery, safe version GC
bounded by the oldest active snapshot, snapshot range scans, and an optional coarse **serializable** mode that
prevents the write-skew anomaly SI allows. Built to a four-page product spec (requirements below).

## Quickstart
```bash
pip install -r requirements.txt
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

<!-- series:begin -->
## More systems I've built from scratch

| Area | Projects |
|---|---|
| Storage & data systems | [Strata](https://github.com/ravirs/strata) · [Tidelog](https://github.com/ravirs/tidelog) · [Floe](https://github.com/ravirs/floe) · [Flint](https://github.com/ravirs/flint) · [Watermark](https://github.com/ravirs/watermark) · [Warden](https://github.com/ravirs/warden) |
| AI infrastructure | [Nearline](https://github.com/ravirs/nearline) · [KVPager](https://github.com/ravirs/kvpager) · [Batchwise](https://github.com/ravirs/batchwise) · [Steadyhand](https://github.com/ravirs/steadyhand) · [Toolgate](https://github.com/ravirs/toolgate) |
| Distributed systems | [Quorum](https://github.com/ravirs/quorum) · [Tandem](https://github.com/ravirs/tandem) · [Burrow](https://github.com/ravirs/burrow) |

Everything else I build (iOS apps, ML/AI tools): **https://ravirs.github.io/**

*Built with [Claude Code](https://claude.com/claude-code) as an AI pair programmer from a written spec, then reviewed and verified with the acceptance tests and benchmarks above.*
<!-- series:end -->
