"""Bounded, stand-alone SQLite process concurrency and lock-recovery experiments."""
from __future__ import annotations

import argparse
import json
import platform
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import delivery

WORKERS = (2, 4)
SCHEDULES = ("normal", "mixed_faults")
EVENTS_PER_WORKER = 8
MIXED_FAULTS = ("after_first_write", "after_second_write", "after_commit", "none")
TIMEOUT = 30.0
SCRIPT = Path(__file__).resolve()


def source_events(n: int) -> list[dict]:
    if not 1 <= n <= 32:
        raise ValueError("event count outside bounded experiment")
    return [{"id": f"synthetic-{i:04d}", "amount": 1 + (17 * i + 11) % 31}
            for i in range(n)]


def first_batches(workers: int, schedule: str) -> list[list[dict]]:
    if workers not in WORKERS or schedule not in SCHEDULES:
        raise ValueError("unsupported experiment cell")
    events = source_events(workers * EVENTS_PER_WORKER)
    batches = []
    for i in range(workers):
        batch = [dict(event, fault="none") for event in
                 events[i * EVENTS_PER_WORKER:(i + 1) * EVENTS_PER_WORKER]]
        if schedule == "mixed_faults":
            batch[-1]["fault"] = MIXED_FAULTS[i]
        batches.append(batch)
    return batches


def expected_exit(batch: list[dict]) -> int:
    return delivery.FAULT_EXIT if any(e["fault"] != "none" for e in batch) else 0


def run_worker(args: argparse.Namespace) -> None:
    path = Path(args.jobs)
    jobs = json.loads(path.read_text(encoding="utf-8"))
    Path(args.ready).touch()
    deadline = time.monotonic() + TIMEOUT
    while not Path(args.start).exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("worker start barrier timed out")
        time.sleep(0.005)
    counts = {"applied": 0, "duplicate": 0}
    for event in jobs:
        status = delivery.apply(args.db, event["id"], event["amount"], args.variant,
                                event["fault"])
        counts[status] += 1
    print(json.dumps(counts, sort_keys=True), flush=True)


def run_phase(db: Path, variant: str, directory: Path, batches: list[list[dict]]) -> dict:
    """Launch real subprocesses, synchronize readiness, release, then collect bounded outputs."""
    directory.mkdir()
    start = directory / "start"
    processes = []
    readies = []
    # Only private synthetic temp files are used. Child output is a tiny JSON object per worker.
    try:
        for i, batch in enumerate(batches):
            job = directory / f"job-{i}.json"
            ready = directory / f"ready-{i}"
            job.write_text(json.dumps(batch), encoding="utf-8")
            readies.append(ready)
            command = [sys.executable, "-B", str(SCRIPT), "worker", str(db), str(job),
                       str(ready), str(start), "--variant", variant]
            processes.append(subprocess.Popen(command, stdout=subprocess.PIPE,
                                               stderr=subprocess.PIPE, text=True))
        deadline = time.monotonic() + TIMEOUT
        while not all(p.exists() for p in readies):
            if any(p.poll() is not None for p in processes):
                raise RuntimeError("child exited before the ready barrier")
            if time.monotonic() >= deadline:
                raise TimeoutError("ready barrier timeout")
            time.sleep(0.005)
        t0 = time.perf_counter()
        start.touch()
        finish_by = time.monotonic() + TIMEOUT
        exit_codes = []
        counts = {"applied": 0, "duplicate": 0}
        reporting = 0
        for process, batch in zip(processes, batches):
            stdout, stderr = process.communicate(timeout=max(0.01, finish_by - time.monotonic()))
            exit_codes.append(process.returncode)
            if process.returncode != expected_exit(batch):
                raise RuntimeError(f"unexpected worker exit {process.returncode}: {stderr.strip()}")
            if process.returncode == 0:
                reported = json.loads(stdout)
                if set(reported) != set(counts) or sum(reported.values()) != len(batch):
                    raise RuntimeError("invalid child result")
                reporting += 1
                for k in counts:
                    counts[k] += reported[k]
        return {"elapsed_seconds": round(time.perf_counter() - t0, 6),
                "exit_codes": exit_codes, "reporting_workers": reporting,
                "reported_applied": counts["applied"], "reported_duplicates": counts["duplicate"],
                "all_ready_before_release": True}
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.communicate()


def expected_state(source: list[dict]) -> dict:
    return {"counter": sum(e["amount"] for e in source),
            "events": [[e["id"], e["amount"]] for e in sorted(source, key=lambda x: x["id"])]}


def integrity_ok(db: Path) -> bool:
    c = delivery.connect(db)
    try:
        return c.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    finally:
        c.close()


def compact(state: dict) -> dict:
    return {"counter": state["counter"], "ledger_count": len(state["events"])}


def matrix_trial(variant: str, workers: int, schedule: str) -> dict:
    batches = first_batches(workers, schedule)
    source = [e for batch in batches for e in batch]
    expected = expected_state(source)
    # Pre-specified prediction is independent of observed DB state. Only the first
    # two injection boundaries leave an incomplete split transaction durable.
    incomplete_total = sum(e["amount"] for e in source
                           if e["fault"] in ("after_first_write", "after_second_write"))
    predicted_error = {"atomic": 0, "marker_first": -incomplete_total,
                       "effect_first": incomplete_total}[variant]
    replay = [[dict(e, fault="none") for e in batch] for batch in batches]
    duplicates = [[dict(e, fault="none") for e in source] for _ in range(workers)]
    with tempfile.TemporaryDirectory(prefix="concurrent-ledger-") as tmp:
        directory = Path(tmp)
        db = directory / "ledger.sqlite"
        delivery.initialize(db)
        first = run_phase(db, variant, directory / "initial", batches)
        after_first = delivery.state(db)
        second = run_phase(db, variant, directory / "replay", replay)
        after_replay = delivery.state(db)
        third = run_phase(db, variant, directory / "duplicates", duplicates)
        after_storm = delivery.state(db)
        ledger_matches = after_storm["events"] == expected["events"]
        error = after_storm["counter"] - expected["counter"]
        stable = after_replay == after_storm
        all_duplicates = third["reported_duplicates"] == workers * len(source) and third["reported_applied"] == 0
        integrity = integrity_ok(db)
        row = {"variant": variant, "workers": workers, "schedule": schedule,
               "unique_events": len(source), "expected_total": expected["counter"],
               "injected_abrupt_exits": sum(expected_exit(batch) != 0 for batch in batches),
               "predicted_counter_error": predicted_error, "observed_counter_error": error,
               "initial_state": compact(after_first), "replayed_state": compact(after_replay),
               "settled_state": compact(after_storm), "exact_ledger_match": ledger_matches,
               "duplicate_storm_stable": stable, "all_storm_attempts_duplicates": all_duplicates,
               "sqlite_integrity_ok": integrity,
               "full_invariant_holds": after_storm == expected,
               "prediction_matches": predicted_error == error,
               "initial_phase": first, "replay_phase": second, "duplicate_phase": third}
        # Negative controls are intentionally broken, but must match their analytical
        # prediction; an unexpected behavior in any variant fails the experiment.
        if not all((ledger_matches, stable, all_duplicates, integrity, predicted_error == error)):
            raise AssertionError(f"protocol failure in {(variant, workers, schedule)}: {row}")
        if row["full_invariant_holds"] != (predicted_error == 0):
            raise AssertionError("full invariant does not match pre-specified prediction")
        return row


def first_delivery_collision(workers: int) -> dict:
    if workers not in WORKERS:
        raise ValueError("unsupported process count")
    events = [dict(e, fault="none") for e in source_events(EVENTS_PER_WORKER)]
    expected = expected_state(events)
    with tempfile.TemporaryDirectory(prefix="first-delivery-") as tmp:
        directory = Path(tmp)
        db = directory / "ledger.sqlite"
        delivery.initialize(db)
        result = run_phase(db, "atomic", directory / "collision", [events for _ in range(workers)])
        final = delivery.state(db)
        row = {"workers": workers, "unique_events": len(events),
               "attempts": workers * len(events), "expected_total": expected["counter"],
               "state": compact(final), "full_invariant_holds": final == expected,
               "exactly_one_apply_per_event": result["reported_applied"] == len(events),
               "reported_applied": result["reported_applied"],
               "reported_duplicates": result["reported_duplicates"],
               "sqlite_integrity_ok": integrity_ok(db), "phase": result}
        if not all((row["full_invariant_holds"], row["exactly_one_apply_per_event"],
                    row["sqlite_integrity_ok"], result["reported_duplicates"] == (workers - 1) * len(events))):
            raise AssertionError("concurrent first-delivery invariant failed")
        return row


def lock_worker(db: Path) -> dict:
    c = sqlite3.connect(db, isolation_level=None, timeout=0.100)
    try:
        t0 = time.perf_counter()
        try:
            c.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower():
                raise
            return {"lock_refused": True, "wait_seconds": round(time.perf_counter() - t0, 6)}
        c.execute("ROLLBACK")
        return {"lock_refused": False, "wait_seconds": round(time.perf_counter() - t0, 6)}
    finally:
        c.close()


def lock_probe() -> dict:
    with tempfile.TemporaryDirectory(prefix="write-lock-") as tmp:
        db = Path(tmp) / "ledger.sqlite"
        delivery.initialize(db)
        c = delivery.connect(db)
        try:
            c.execute("BEGIN IMMEDIATE")
            # The parent holds this actual write reservation throughout the child attempt.
            child = subprocess.run([sys.executable, "-B", str(SCRIPT), "lock-worker", str(db)],
                                   check=True, capture_output=True, text=True, timeout=TIMEOUT)
            locked = json.loads(child.stdout)
            c.execute("ROLLBACK")
        finally:
            if c.in_transaction:
                c.execute("ROLLBACK")
            c.close()
        t0 = time.perf_counter()
        status = delivery.apply(db, "lock-probe", 7)
        retry_seconds = round(time.perf_counter() - t0, 6)
        final = delivery.state(db)
        row = {"requested_busy_timeout_ms": 100, "lock_refused": locked["lock_refused"],
               "wait_seconds": locked["wait_seconds"], "retry_seconds": retry_seconds,
               "retry_status": status, "final_state": compact(final),
               "full_invariant_holds": final == {"counter": 7, "events": [["lock-probe", 7]]},
               "sqlite_integrity_ok": integrity_ok(db)}
        if not all((row["lock_refused"], status == "applied", row["full_invariant_holds"],
                    row["sqlite_integrity_ok"])):
            raise AssertionError("write-lock probe failed")
        return row


def semantic_projection(observed: dict) -> dict:
    """Keep stable outcomes, remove runtime metadata and machine-dependent timings."""
    def walk(value):
        if isinstance(value, dict):
            return {k: walk(v) for k, v in value.items()
                    if k not in {"runtime", "elapsed_seconds", "wait_seconds", "retry_seconds"}}
        if isinstance(value, list):
            return [walk(x) for x in value]
        return value
    return walk(observed)


def run(semantic: bool = False) -> dict:
    rows = [matrix_trial(v, w, s) for v in delivery.VARIANTS for w in WORKERS for s in SCHEDULES]
    collisions = [first_delivery_collision(w) for w in WORKERS]
    lock = lock_probe()
    observed = {"protocol": "concurrent-delivery-v1", "matrix_trials": rows,
                "first_delivery_trials": collisions, "lock_probe": lock,
                "summary": {"matrix_trials": len(rows),
                            "matrix_worker_processes": sum(3 * r["workers"] for r in rows),
                            "matrix_abrupt_exits": sum(r["injected_abrupt_exits"] for r in rows),
                            "prediction_matches": sum(r["prediction_matches"] for r in rows),
                            "full_invariant_passes": {v: sum(r["variant"] == v and r["full_invariant_holds"] for r in rows)
                                                        for v in delivery.VARIANTS},
                            "first_delivery_passes": sum(r["full_invariant_holds"] for r in collisions),
                            "lock_probe_pass": lock["full_invariant_holds"] and lock["lock_refused"]},
                "runtime": {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                            "os_family": platform.system()}}
    return semantic_projection(observed) if semantic else observed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    experiment = sub.add_parser("experiment")
    experiment.add_argument("--semantic", action="store_true")
    worker = sub.add_parser("worker")
    for name in ("db", "jobs", "ready", "start"):
        worker.add_argument(name)
    worker.add_argument("--variant", choices=delivery.VARIANTS, required=True)
    lock = sub.add_parser("lock-worker")
    lock.add_argument("db", type=Path)
    args = parser.parse_args()
    if args.command == "worker":
        run_worker(args)
    elif args.command == "lock-worker":
        print(json.dumps(lock_worker(args.db)))
    else:
        print(json.dumps(run(args.semantic), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
