# Reliable AI Systems

Independent engineering experiments about failure boundaries in AI-enabled applications. The examples are deliberately generic and small; they do not implement an agent runtime or a commercial system.

## Experiment 01 — Crash, replay, and idempotency

A simulated result-processing worker receives a synthetic event with a stable ID and an amount. It writes both an event marker and a local SQLite counter increment. The invariant is explicit: after an event is retried, the counter reflects the event exactly once and the ledger contains exactly one matching entry.

The experiment compares three implementations:

- **Atomic:** event marker and counter update share one SQLite transaction.
- **Marker first:** marker is committed before completing the counter update.
- **Effect first:** counter is committed before the marker.

The latter two are **deliberately flawed educational examples**; do not use them as production patterns. Every trial creates a fresh temporary database, launches a real child Python process, terminates it with exit code 97 at a selected boundary using `os._exit` (no ordinary cleanup), reads durable state, and replays the identical event in another child. Normal completion is also tested. No external queue, broker, API, model, customer data, or network service is involved.

## Reproduce

Python 3.10+ with standard-library SQLite support.

```bash
python -m unittest -v
python delivery.py experiment
```

The experiment runs 12 isolated trials: three implementations × four fault schedules. The synthetic event amount is 11. An invariant pass means the persisted counter equals 11 and the ledger contains exactly the one expected event, after one retry. Every trial is repeated in a separately recreated database so results do not depend on prior trials.

| Implementation | Injection point | Initial exit | Counter after first child | Counter after replay | Invariant |
| --- | --- | ---: | ---: | ---: | --- |
| atomic | none | 0 | 11 | 11 | PASS |
| atomic | after_first_write | 97 | 0 | 11 | PASS |
| atomic | after_second_write | 97 | 0 | 11 | PASS |
| atomic | after_commit | 97 | 11 | 11 | PASS |
| marker_first | none | 0 | 11 | 11 | PASS |
| marker_first | after_first_write | 97 | 0 | 0 | FAIL |
| marker_first | after_second_write | 97 | 0 | 0 | FAIL |
| marker_first | after_commit | 97 | 11 | 11 | PASS |
| effect_first | none | 0 | 11 | 11 | PASS |
| effect_first | after_first_write | 97 | 11 | 22 | FAIL |
| effect_first | after_second_write | 97 | 11 | 22 | FAIL |
| effect_first | after_commit | 97 | 11 | 11 | PASS |

Atomic transaction: 4/4 passes. Marker first: 2/4; crash between commits causes the retry to be incorrectly treated as already processed. Effect first: 2/4; a crash between commits permits duplicate application. A crash immediately after the atomic commit is safe in this experiment because the retry finds the durable event marker and does not increment again. The design also rejects an event ID reused with a different payload.

See [results.json](results.json) for the recorded post-crash and post-replay states. Six local regression tests passed, including actual subprocess termination at all atomic fault points, duplicate detection, bad-input rejection and both deliberately flawed outcomes.

## What this does not prove

This is not distributed exactly-once delivery. It only demonstrates an atomic, local database mutation under a simulated crash-and-retry protocol, with a stable event ID and a single SQLite file. It does not exercise concurrent producers, storage hardware faults, power loss, replicated databases, network partitions, backpressure or actual LLM/API calls. SQLite's durability depends on its configured sync mode and storage environment. External side effects (email, payments, third-party tools) do not become atomic by adding a local transaction. The toy counter models successful application, not permissions or real business actions.

Further experiments may investigate typed validation, timeout handling and concurrency. Only completed experiments are counted here.

## Provenance

Fresh standalone implementation of elementary transactional processing; standard library and local synthetic event data only. MIT licensed.
