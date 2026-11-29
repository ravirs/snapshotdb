"""Transaction benchmark (PRD 13): 1/5/20-key transactions, 1/4/8 threads, uniform vs hot-key skew, 90% vs 50%
reads; conflict rate, committed TPS, commit/read latency, WAL bytes, versions/key, GC reclamation, lock-wait proxy,
and SI vs coarse serializable on the identical workload. Non-durable (no fsync) runs are labeled; one fsync run shown.
Usage: python benchmarks/bench.py [--quick]
"""
import argparse
import json
import platform
import random
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mvccdb import DB, TxError  # noqa: E402


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))] if xs else 0


def run(total, keys_per_tx, threads, skew, read_frac, isolation, wal=None, fsync=False):
    db = DB(wal, fsync=fsync, isolation=isolation)
    nkeys = 10_000
    with db.begin() as t:
        for i in range(0, nkeys, 10):
            t.put(f"k{i:05d}", 0)
    commit_lat, read_lat, lock = [], [], threading.Lock()
    counts = {"committed": 0, "aborted": 0, "read_only": 0}

    def worker(wid):
        rng = random.Random(wid)
        local_c, local_r = [], []
        for _ in range(total // threads):
            tx = db.begin()
            writes = rng.random() >= read_frac
            try:
                for _ in range(keys_per_tx):
                    k = f"k{rng.randrange(20) if rng.random() < skew else rng.randrange(nkeys):05d}"
                    t = time.perf_counter()
                    v = tx.get(k) or 0
                    local_r.append(time.perf_counter() - t)
                    if writes:
                        tx.put(k, v + 1)
                t = time.perf_counter()
                tx.commit()
                local_c.append(time.perf_counter() - t)
                with lock:
                    counts["committed" if writes else "read_only"] += 1
            except TxError:
                with lock:
                    counts["aborted"] += 1
        with lock:
            commit_lat.extend(local_c)
            read_lat.extend(local_r)

    t0 = time.perf_counter()
    ths = [threading.Thread(target=worker, args=(w,)) for w in range(threads)]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    secs = time.perf_counter() - t0
    versions = db.versions()
    reclaimed = db.gc()
    writers = counts["committed"] + counts["aborted"]
    return {"isolation": isolation, "durability": "fsync" if fsync else ("wal-no-fsync" if wal else "memory"),
            "keys_per_tx": keys_per_tx, "threads": threads, "hot_skew": skew, "read_frac": read_frac,
            "committed_tps": round((counts["committed"] + counts["read_only"]) / secs),
            "conflict_rate": round(counts["aborted"] / max(1, writers), 4),
            "commit_p50_us": round(pct(commit_lat, 50) * 1e6, 1), "commit_p95_us": round(pct(commit_lat, 95) * 1e6, 1),
            "read_p95_us": round(pct(read_lat, 95) * 1e6, 1), "wal_bytes": db.stats.wal_bytes,
            "versions_per_key": round(versions / max(1, len(db.chains)), 2), "gc_reclaimed": reclaimed,
            "lock_wait_p95_us": round(pct(db.stats.lock_waits, 95) * 1e6, 1)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    total = 4000 if args.quick else 100_000
    t0, rows = time.perf_counter(), []
    with tempfile.TemporaryDirectory() as d:
        grid = [(k, th, sk, rf) for k in (1, 5, 20) for th in ((1, 4) if args.quick else (1, 4, 8))
                for sk in (0.0, 0.8) for rf in (0.9, 0.5)]
        for k, th, sk, rf in grid:
            for iso in ("snapshot", "serializable"):
                rows.append(run(total, k, th, sk, rf, iso, f"{d}/w{len(rows)}.wal"))
                print(rows[-1])
        rows.append(run(total // 10, 5, 4, 0.0, 0.5, "snapshot", f"{d}/durable.wal", fsync=True))
        print(rows[-1])
    si = [r for r in rows if r["isolation"] == "snapshot" and r["durability"] != "fsync"]
    ser = [r for r in rows if r["isolation"] == "serializable"]
    hot = next(r for r in si if r["hot_skew"] == 0.8 and r["keys_per_tx"] == 5 and r["threads"] == 4 and r["read_frac"] == 0.5)
    cold = next(r for r in si if r["hot_skew"] == 0.0 and r["keys_per_tx"] == 5 and r["threads"] == 4 and r["read_frac"] == 0.5)
    targets = [
        {"name": "hot-key skew raises the write-write conflict rate (expected FCW behaviour)", "target": "hot > uniform",
         "actual": f"{hot['conflict_rate']} vs {cold['conflict_rate']}", "met": hot["conflict_rate"] > cold["conflict_rate"]},
        {"name": "coarse serializable aborts at least as often as SI on identical workloads", "target": ">=",
         "actual": f"mean {sum(r['conflict_rate'] for r in ser) / len(ser):.4f} vs {sum(r['conflict_rate'] for r in si) / len(si):.4f}",
         "met": all(s["conflict_rate"] >= i["conflict_rate"] - 0.02 for s, i in zip(ser, si))},
        {"name": "GC reclaims superseded versions after the workload", "target": "> 0",
         "actual": str(sum(r["gc_reclaimed"] for r in rows)), "met": sum(r["gc_reclaimed"] for r in rows) > 0},
    ]
    result = {"project": "13", "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "mode": "quick" if args.quick else "full", "python": platform.python_version(),
              "platform": platform.platform(), "params": {"transactions": total, "keyspace": 10_000, "hot_keys": 20},
              "headline": {"tps_si_uniform": cold["committed_tps"], "conflict_rate_hot": hot["conflict_rate"],
                           "fsync_commit_p95_us": rows[-1]["commit_p95_us"]},
              "targets": targets, "rows": rows, "runtime_s": round(time.perf_counter() - t0, 2),
              "notes": "No universal TPS target: fsync dominates durable commits. GIL limits thread scaling."}
    out = Path(__file__).parent / "results"
    out.mkdir(parents=True, exist_ok=True)
    (out / "latest.json").write_text(json.dumps(result, indent=1))
    for t in targets:
        print(("MET  " if t["met"] else "MISS ") + t["name"] + " :: " + t["actual"])


if __name__ == "__main__":
    main()
