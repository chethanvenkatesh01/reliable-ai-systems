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

This first experiment is not distributed exactly-once delivery. It demonstrates an atomic, local database mutation under a simulated crash-and-retry protocol, with a stable event ID and a single SQLite file. It does not exercise concurrent producers (addressed separately below), storage hardware faults, power loss, replicated databases, network partitions, backpressure or actual LLM/API calls. SQLite's durability depends on its configured sync mode and storage environment. External side effects (email, payments, third-party tools) do not become atomic by adding a local transaction. The counter models successful application, not permissions or real business actions.

## Experiment 02 — Concurrent delivery, abrupt exit, and lock recovery

The [pre-run protocol](EXPERIMENT_02_PROTOCOL.md) fixes hypotheses, workloads and exact acceptance criteria. This experiment extends the original single-event study with actual, separately started Python processes. It tests concurrent first-delivery collisions as well as concurrent recovery and duplicate replay, rather than treating a duplicate against an already settled ledger as the only concurrency test.

### Reproduce

```bash
python -m unittest -v
python concurrent_delivery.py experiment
python concurrent_delivery.py experiment --semantic
python -c "import json, concurrent_delivery as c; assert c.run(semantic=True) == json.load(open('concurrent_semantic.json'))"
```

Every matrix cell starts a new temporary SQLite database. Three child generations (initial delivery, full replay, duplicate storm) use a readiness barrier and a maximum of four child processes at any time. Initial events and replay partitions are disjoint between workers so predictions about incomplete split transactions do not depend on scheduling. The separate first-delivery collision trials deliberately give every worker identical, previously unseen IDs. The write-lock probe forces contention by retaining a write reservation until a child fails with an explicit bounded lock timeout.

### Observed semantic outcomes

The 3 variants × 2 worker counts × 2 schedules yielded **12 matrix trials**, 108 matrix child processes, 288 unique-event instances across recreated databases, 1,536 planned processing attempts, and 15 injected abrupt process exits. All 12 exact counter-error predictions matched the measured results. All observed final ledgers matched the synthetic source and passed SQLite integrity checks. Every settled duplicate storm reported duplicate-only outcomes and made no further counter change. That property alone is insufficient: a settled but incorrect total can also be stable.

The six `normal` trials (no injected crashes) all passed. Mixed-fault results:

| Variant | Workers | Expected total | Abrupt exits | Observed total | Signed error | Full invariant |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| atomic | 2 | 248 | 2 | 248 | 0 | PASS |
| atomic | 4 | 508 | 3 | 508 | 0 | PASS |
| marker_first | 2 | 248 | 2 | 222 | -26 | FAIL (negative control) |
| marker_first | 4 | 508 | 3 | 482 | -26 | FAIL (negative control) |
| effect_first | 2 | 248 | 2 | 274 | +26 | FAIL (negative control) |
| effect_first | 4 | 508 | 3 | 534 | +26 | FAIL (negative control) |

Atomic passed 4/4 matrix cells. Each split negative control passed 2/4; faults after an incomplete split caused the predicted deficit or surplus.

**First-delivery collisions (atomic only):** 2 and 4 concurrent workers delivered the same eight previously unseen IDs (16 and 32 attempts). In both trials, exactly eight applications succeeded; the remaining 8 and 24 attempts reported duplicates. Each final ledger listed eight IDs with the exact expected total 107. This is a stronger test of stable-ID atomic application than replaying a settled ledger.

**Write-lock probe:** a child requested a 100 ms SQLite busy timeout while the parent held a write transaction. It observed lock refusal; after release, an ordinary atomic delivery succeeded with exactly one entry and total 7. On the observed local Linux run (Python 3.12.16, SQLite 3.55.0), the measured busy wait was 0.102 seconds and the subsequent application took 0.0004 seconds. These are one-shot environment-specific measurements, not service-level objectives.

The [observed results](concurrent_observed.json) retain per-stage measurements and runtime metadata. The [semantic fixture](concurrent_semantic.json) retains exact outcomes but excludes timing and runtime metadata. Two separate full local executions produced equal semantic results. CI is configured to compare a newly executed semantic projection to the fixture, rather than asserting machine-dependent latency. Seven additional regression tests exercise batch allocation, parameter validation, concurrent mixed-fault recovery, negative controls, first-delivery collisions, lock contention and projection integrity; together with the six original tests, all 13 passed in the local staging environment.

### Limits

The shared barrier ensures all child processes are ready before release, not simultaneous CPU scheduling. SQLite serializes writers, and these are tiny single-host workloads with bounded process counts. Phase times exclude child startup/readiness, include barrier-release-to-collection and completion overhead, and are one-shot observations, not throughput or scaling measurements. Split negative controls receive disjoint new events: their behavior under arbitrary races on the same new IDs is not characterized. This experiment does not address distributed coordination, network partitions, torn storage writes, externally observable side effects, queue guarantees, or recovery after machine power loss. The 100 ms probe measures the configured busy wait and is not a production retry policy. It does not model live AI calls; advice on deployment requires independent system-, workload-, and storage-specific evidence.

## Provenance

Fresh standalone implementation of elementary transactional processing and process-based experimental harnesses; standard library and local synthetic event data only. MIT licensed. Neither experiment connects to a network, external database, model provider, or customer system. No external code or dataset was copied.
