"""A local SQLite crash/replay experiment for idempotent event processing.

No external models, APIs, queue services or side effects are involved.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

FAULT_EXIT = 97
VARIANTS = ("atomic", "marker_first", "effect_first")
FAULTS = ("none", "after_first_write", "after_second_write", "after_commit")


def connect(path: Path | str) -> sqlite3.Connection:
    c = sqlite3.connect(path, isolation_level=None, timeout=10)
    c.execute("PRAGMA synchronous=FULL")
    return c


def initialize(path: Path | str) -> None:
    c = connect(path)
    try:
        c.execute("CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, amount INTEGER NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK(id=1), value INTEGER NOT NULL)")
        c.execute("INSERT OR IGNORE INTO counter (id,value) VALUES (1,0)")
    finally:
        c.close()


def fail_if(chosen: str, step: str) -> None:
    if chosen == step:
        # Simulate abrupt process termination: no finally blocks or connection cleanup.
        os._exit(FAULT_EXIT)


def apply(path: Path | str, event_id: str, amount: int, variant: str = "atomic",
          fault: str = "none") -> str:
    if variant not in VARIANTS or fault not in FAULTS:
        raise ValueError("unknown variant or fault")
    if not event_id or len(event_id) > 128 or type(amount) is not int or not 1 <= amount <= 1_000_000:
        raise ValueError("invalid synthetic event")
    initialize(path)
    c = connect(path)
    try:
        c.execute("BEGIN IMMEDIATE")
        existing = c.execute("SELECT amount FROM events WHERE id=?", (event_id,)).fetchone()
        if existing is not None:
            if existing[0] != amount:
                raise ValueError("event ID reused with different payload")
            c.execute("COMMIT")
            return "duplicate"

        if variant == "effect_first":
            c.execute("UPDATE counter SET value=value+? WHERE id=1", (amount,))
        else:
            c.execute("INSERT INTO events(id,amount) VALUES (?,?)", (event_id, amount))

        # The split variants intentionally commit the first half separately.
        if variant != "atomic":
            c.execute("COMMIT")
        fail_if(fault, "after_first_write")
        if variant != "atomic":
            c.execute("BEGIN IMMEDIATE")

        if variant == "effect_first":
            c.execute("INSERT INTO events(id,amount) VALUES (?,?)", (event_id, amount))
        else:
            c.execute("UPDATE counter SET value=value+? WHERE id=1", (amount,))
        fail_if(fault, "after_second_write")
        c.execute("COMMIT")
        fail_if(fault, "after_commit")
        return "applied"
    except BaseException:
        if c.in_transaction:
            c.execute("ROLLBACK")
        raise
    finally:
        c.close()


def state(path: Path | str) -> dict:
    c = connect(path)
    try:
        value = c.execute("SELECT value FROM counter WHERE id=1").fetchone()[0]
        events = c.execute("SELECT id,amount FROM events ORDER BY id").fetchall()
        return {"counter": value, "events": [list(r) for r in events]}
    finally:
        c.close()


def trial(variant: str, fault: str) -> dict:
    """Use actual child processes, persistent temp DB, and a replay after exit."""
    with tempfile.TemporaryDirectory(prefix="delivery-lab-") as tmp:
        db = Path(tmp) / "lab.sqlite"
        initialize(db)
        script = Path(__file__).resolve()
        command = [sys.executable, "-B", str(script), "worker", str(db), "evt-1", "11",
                   "--variant", variant]
        first = subprocess.run(command + ["--fault", fault], capture_output=True, text=True,
                               timeout=30)
        first_expected = 0 if fault == "none" else FAULT_EXIT
        if first.returncode != first_expected:
            raise RuntimeError(f"unexpected child exit {first.returncode}: {first.stderr}")
        after_first = state(db)
        replay = subprocess.run(command, capture_output=True, text=True, timeout=30)
        if replay.returncode != 0:
            raise RuntimeError(f"replay failed {replay.returncode}: {replay.stderr}")
        final = state(db)
        return {"variant": variant, "fault": fault, "first_exit": first.returncode,
                "after_first": after_first, "after_replay": final,
                "replay_status": replay.stdout.strip(),
                "invariant_holds": final == {"counter": 11, "events": [["evt-1", 11]]}}


def run() -> dict:
    rows = [trial(v, f) for v in VARIANTS for f in FAULTS]
    return {"trials": len(rows), "amount": 11, "rows": rows,
            "summary": [{"variant": v,
                         "trials": sum(r["variant"] == v for r in rows),
                         "invariant_passes": sum(r["variant"] == v and r["invariant_holds"]
                                                for r in rows)}
                        for v in VARIANTS]}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="mode")
    sub.add_parser("experiment")
    worker = sub.add_parser("worker")
    worker.add_argument("db")
    worker.add_argument("event_id")
    worker.add_argument("amount", type=int)
    worker.add_argument("--variant", choices=VARIANTS, default="atomic")
    worker.add_argument("--fault", choices=FAULTS, default="none")
    a = p.parse_args()
    if a.mode == "worker":
        print(apply(a.db, a.event_id, a.amount, a.variant, a.fault))
    else:
        print(json.dumps(run(), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
