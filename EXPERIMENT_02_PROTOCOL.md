# Experiment 02 — Concurrent delivery, recovery, and contention

## Pre-run protocol

This protocol fixes research questions, variants, workloads, comparisons and acceptance criteria before the harness is run. It is an implementation study of a generic local SQLite ledger, not a production AI system or distributed delivery benchmark.

### Questions and hypotheses

1. Under concurrent delivery and abrupt process exit, does an atomic marker/effect transaction preserve the final ledger and total, while independently committed marker-first and effect-first variants remain vulnerable?
2. Does the atomic implementation apply first-time duplicate deliveries only once when several child processes receive identical event IDs simultaneously?
3. Can a bounded SQLite lock timeout be observed under deliberately held write contention, followed by successful application after release?

The predictions are directional and exact (where possible), not a bandwidth or latency target. A crash after the first or second write, before the final commit, can leave a first-half durable effect in the split variants. Marker-first should lose that amount after retry; effect-first should add it twice. Atomic should preserve the full result. A crash after the final COMMIT is expected to leave both writes durable.

### Study design

- Use three variants from Experiment 01, two process counts (2/4), and two schedules (normal/mixed_faults): **12 independently recreated database trials**.
- Each process gets 8 disjoint synthetic event IDs in the initial phase. Amounts are deterministic positive integers by index. In `mixed_faults`, the last event of worker indices 0/1/2/3 is assigned `after_first_write`/`after_second_write`/`after_commit`/`none`, respectively. `normal` assigns `none` to every worker. Disjoint first delivery and retry partitions isolate new-event interleavings from duplicate races.
- For each phase, all separately launched child interpreters announce readiness; the parent releases a shared barrier only after all are ready. There is no guarantee of simultaneous CPU scheduling; SQLite serializes writers. Each first-phase worker with an injected fault exits by `os._exit(97)`, then the parent records durable state. A separate worker generation replays all event IDs; a third generation delivers every same ID to every worker against the settled state.
- Atomic-only first-delivery collision trials use 2/4 workers against a fresh DB, all receiving the same 8 ID/payload pairs. This isolates the concurrency fault that a mere replay of already recorded IDs would miss.
- A separate lock probe holds a write transaction in the parent, then starts a child with a 100 ms busy timeout to attempt a write reservation. The parent retains the lock until the child exits, releases it, and verifies an ordinary atomic delivery. Busy failure is explicit; the tiny probe is not a throughput benchmark or a production retry policy.

### Measured outcomes and gates

For each matrix trial, retain expected total, post-crash/post-replay/post-storm counter and ledger counts, predicted signed error from incomplete split writes, actual signed error, final ledger equality, duplicate stability, expected versus actual exits, SQLite integrity check, and per-stage elapsed time. Check that final total agrees with exact pre-specified prediction, the ledger matches the synthetic source, and the duplicate storm makes no further effect. Atomic trials must satisfy the full invariant; intentionally flawed controls must exhibit the predicted deficit/surplus under mixed faults. The normal controls must satisfy the full invariant.

First-delivery trials require the exact 8-record ledger, exact expected total and exactly one successful apply per unique event (other attempts must report duplicate). The lock probe requires a lock-specific failure while held and successful atomic recovery afterward. Any unforeseen child exit, timeout, invariant mismatch or data mismatch fails the executable study; timing is descriptive only.

### Reproducibility and scope

The standard-library-only harness recreates all input data and all temporary state. Repeatable semantic outputs omit wall-clock measurements and runtime metadata; observed timing artifacts preserve the actual runtime environment metadata (OS family, Python and SQLite versions), never a machine name, user path, credentials or network data. Re-run the protocol and compare the semantic projection byte-for-structure. The CI matrix will enforce semantic equality, not machine-specific timing. Do not claim distributed exactly-once delivery, real-time storage durability, power-failure immunity, external side-effect atomicity, linear scalability, or production throughput from these experiments.
