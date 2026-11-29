"""CLI: mvcc scenario --file F --isolation snapshot|serializable | mvcc demo."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from .db import DB, WriteConflict
from .scenario import load, run_schedule

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


def show(log: list[dict]) -> None:
    for e in log:
        detail = {k: v for k, v in e.items() if k not in ("tx", "op", "ok")}
        print(f"   {e['tx']:<3} {e['op']:<8} {'ok ' if e['ok'] else 'ERR'} {json.dumps(detail)}")


def demo() -> int:
    db = DB()
    with db.begin() as t:
        t.put("x", 1)
    r = db.begin()
    with db.begin() as w:
        w.put("x", 2)
    print(f"1) repeatable read: reader snapshot {r.snapshot} still sees x={r.get('x')} after a concurrent commit "
          f"(new readers see {db.begin().get('x')})")
    sc = load(EXAMPLES / "lost-update.json")
    print("2) same-key conflict (lost update prevented, first committer wins):")
    show(run_schedule(DB(), sc["steps"], sc["seed"]))
    sc = load(EXAMPLES / "write-skew.json")
    for iso in ("snapshot", "serializable"):
        d = DB(isolation=iso)
        log = run_schedule(d, sc["steps"], sc["seed"])
        final = d.begin()
        state = {k: final.get(k) for k in ("alice", "bob")}
        print(f"3) write skew under {iso}: final {state} -> invariant "
              f"{'VIOLATED (expected under SI)' if 'on' not in state.values() else 'held'}")
        show(log[-2:])
    with tempfile.TemporaryDirectory() as tmp:
        wal = Path(tmp) / "db.wal"
        code = (f"import sys; sys.path.insert(0, {str(Path(__file__).parents[1])!r}); from mvccdb import DB\n"
                f"db = DB({str(wal)!r})\n"
                "with db.begin() as t:\n    t.put('a', 1); t.put('b', 1)\n"
                "db.crash_point = 'after_wal_fsync'\n"
                "t = db.begin(); t.put('a', 2); t.put('b', 2); t.commit()\n")
        rc = subprocess.run([sys.executable, "-c", code]).returncode
        db2 = DB(wal)
        t = db2.begin()
        print(f"4) killed after WAL fsync, before in-memory publish (rc={rc}); recovered atomically: "
              f"a={t.get('a')} b={t.get('b')} global_ts={db2.global_ts}")
    db = DB()
    with db.begin() as t:
        t.put("k", "v1")
    old = db.begin()
    for i in range(2, 6):
        with db.begin() as t:
            t.put("k", f"v{i}")
    with db.begin() as t:
        t.delete("k")
    before = db.versions()
    db.gc()
    print(f"5) long reader pins snapshot {old.snapshot}: GC keeps {db.versions()}/{before} versions, reader sees "
          f"{old.get('k')!r}; after it finishes, GC reclaims {(old.commit(), db.gc())[1]} more -> {db.versions()} left")
    try:
        a, b = db.begin(), db.begin()
        a.put("z", 1)
        b.put("z", 2)
        a.commit()
        b.commit()
    except WriteConflict as exc:
        print(f"6) {exc}")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="mvcc")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("scenario")
    s.add_argument("--file", required=True)
    s.add_argument("--isolation", choices=["snapshot", "serializable"], default="snapshot")
    sub.add_parser("demo")
    args = ap.parse_args(argv)
    if args.cmd == "demo":
        return demo()
    sc = load(args.file)
    print(sc.get("description", ""))
    db = DB(isolation=args.isolation)
    show(run_schedule(db, sc["steps"], sc.get("seed")))
    t = db.begin()
    print("final:", {k: t.get(k) for k in db.keys})
    return 0
