# Crash-recovery demonstration

## Reproduce the failure tests

With JDK 21+ and a running Docker daemon:

```bash
mvn verify -Dit.test=ReliabilityIT
```

The `killedWorkerAfterDatabaseEffectRecoversWithoutDuplicatingEffect` case starts a real
worker JVM, submits `db_write`, waits for the database effect, kills that exact worker,
and verifies its child exits. It then advances lease expiry in PostgreSQL to make the
test deterministic, recovers the task, and runs a replacement attempt.

The benchmark recovery case uses real elapsed lease expiry rather than advancing time;
see [benchmark instructions](../benchmarks/README.md) for its measured results.

## Incident-style explanation

**Symptom:** an attempt is `running`, its owner is gone, and a task effect is already
committed. The client has no confirmed successful completion.

**Cause:** the worker was killed during the explicit post-effect/pre-completion window.
The effect and engine outcome can be separated by a process failure.

**Detection:** the five-second lease expires. A live worker's reconciliation finds the
expired attempt under a workflow lock and records `lease_expired`, including the unknown
execution outcome. The original failed attempt stays in history.

**Recovery:** when the policy permits, the task enters `retry_wait` with a recorded eligible
time. A replacement claim has a new attempt number and ownership token. The stable task UUID
is unchanged.

**Effect safety:** the replacement `db_write` encounters the existing unique effect with the
same value. It does not create a duplicate. Completion confirms the effect and terminal
state under current ownership.

**Stale owner:** its heartbeat, effect, or completion is rejected after expiry or replacement.
Even a physically running old child cannot write this fenced database effect.

**Observed test assertions:** two attempts, one effect with the expected value, successful
workflow completion, recorded lease-expiry category, and no surviving child from the killed
parent. Separate tests prove cancellation races, timeout reaping, and graceful shutdown.

**Limits:** a one-attempt policy exhausts its budget and records failure instead of rerunning.
The engine cannot infer whether an arbitrary external effect happened or undo completed
effects on cancellation. Idempotency/fencing must be provided by each effect system.

## Inspect locally

Submit a crash-injection task with a retry budget:

```bash
curl -i http://localhost:8080/workflows \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: recovery-demo-1' \
  -d '{"tasks":[{"id":"write","type":"db_write","parameters":{"value":7,"afterEffectMillis":3000},"policy":{"maxAttempts":3,"timeoutMillis":30000,"retryDelayMillis":100}}]}'
```

Inspect workflow and attempt history using its returned identifier. The automated benchmark
selects and kills only a worker in its own isolated Compose project; do not kill unrelated
containers or manually requeue tasks whose effect contract is unknown.
