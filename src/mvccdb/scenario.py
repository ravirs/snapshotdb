"""Deterministic transaction schedules: explicit per-transaction steps interleaved in file order."""
from __future__ import annotations

import json
from pathlib import Path

from .db import DB, TxError


def run_schedule(db: DB, steps: list[dict], seed_data: dict | None = None) -> list[dict]:
    if seed_data:
        with db.begin() as tx:
            for k, v in seed_data.items():
                tx.put(k, v)
    txs, log = {}, []
    for st in steps:
        name, op = st["tx"], st["op"]
        out: dict = {"tx": name, "op": op}
        try:
            if op == "begin":
                txs[name] = db.begin()
                out["snapshot"] = txs[name].snapshot
            elif op == "get":
                out |= {"key": st["key"], "value": txs[name].get(st["key"])}
            elif op == "put":
                txs[name].put(st["key"], st["value"])
                out["key"] = st["key"]
            elif op == "delete":
                txs[name].delete(st["key"])
                out["key"] = st["key"]
            elif op == "scan":
                out["rows"] = txs[name].scan(st.get("lo"), st.get("hi"))
            elif op == "commit":
                out["commit_ts"] = txs[name].commit()
            elif op == "rollback":
                txs[name].rollback()
            else:
                raise TxError(f"unknown op {op}")
            out["ok"] = True
        except TxError as exc:
            out |= {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        log.append(out)
    return log


def load(path: str | Path) -> dict:
    return json.loads(Path(path).read_text())
