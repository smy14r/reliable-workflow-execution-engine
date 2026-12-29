# Core design and guarantees

## Problem and boundaries

The API durably accepts bounded task DAGs and returns a workflow identifier. Workers
independently claim ready tasks, supervise locally allowlisted child JVMs, and persist
outcomes. PostgreSQL is the source of truth, queue, ownership arbiter, and chosen effect store.

| Component | Responsibility |
| --- | --- |
| API controller and validator | Contracts, graph validation, normalized submission identity, inspection, cancellation |
| Repository | Explicit SQL transactions, claims, leases, retries, dependency propagation, effect fencing |
| Worker and executor | Polling, child supervision, metrics, error reporting, graceful shutdown |
| Child JVM | Trusted allowlisted computation; optional fenced database effect |

The design intentionally keeps one Maven codebase, separate API/worker entry points, one
database, and no broker, dashboard, dynamic code loading, or agent framework.

## Invariants and transaction order

1. Submission persists the workflow, all tasks, and all edges atomically.
2. A unique submission key maps to one normalized request hash. Same request returns the
   existing workflow; different request returns a conflict.
3. Claims, heartbeats, effects, completion, cancellation, and recovery acquire the workflow
   row before modifying its tasks or attempts. Competing claims skip locked workflows.
4. Each task has at most one durable running attempt, enforced by a partial unique index.
5. A ready task has only successful prerequisites. Failure/skipping propagates transitively.
   Dependency changes and workflow aggregation commit with completion.
6. Handlers run outside engine transactions; no database lock covers their runtime.
7. Ownership requires the attempt id, task id, owner, token, running state, and unexpired lease.
   Renewal cannot resurrect expired ownership.

Per-workflow serialization avoids racing fan-in updates and inconsistent workflow status.
It deliberately trades peak scheduling throughput for simple correctness within 100 tasks
and 1000 edges. Independent handlers still execute concurrently.

## Failure model

Execution attempts are **at least once when the declared policy permits recovery**.
The compatible default is one attempt: a crash may become a recorded failure, not an
implicit retry. An attempt budget is never exceeded.

Five-second leases use PostgreSQL time; renewal runs every 500 ms. Recovery records expired
attempts as failed with category `lease_expired`, then schedules a bounded retry or permanent
task failure. Late owners cannot commit completion or effects after expiry.

Transient errors, timeouts, lease expiry, and shutdown retry with persisted exponential
backoff and jitter. Permanent errors do not. Attempt history is immutable after termination;
failed attempts remain visible even if a later attempt succeeds.

If a database operation or rollback fails, the API returns an explicit unavailable error.
A worker does not turn a failed durable update into success or silently manufacture a
handler failure; it stops and leaves recovery to durable state.

## Effects and the crash-after-effect window

The `db_write` handler writes `task_effects` under current ownership, using the stable task
UUID as the unique effect key. Repetition with the same value is idempotent; conflicting
values fail explicitly. Completion ensures the same effect and terminal task/attempt state
in one transaction.

The controlled `afterEffectMillis` delay allows killing a worker after effect commit but
before completion. Recovery creates another attempt without creating another effect.
This is a demonstrated guarantee for this PostgreSQL effect, not arbitrary HTTP services,
files, payments, or model providers. Those require their own idempotency or fencing contracts.

## Timeouts, cancellation, and shutdown

Each task runs in a child JVM selected from local code, never an API-supplied class or command.
The child receives a bounded trusted protocol over stdin; database credentials are not
command-line arguments or log payloads. A 64 MiB heap bounds child heap usage, not total
process resources and not a security sandbox.

An independent watchdog terminates a child at its wall-clock deadline, including JVM
startup, even if a heartbeat database call is blocked. The supervisor confirms process
exit before reporting the outcome. Exit confirmation is bounded and an unconfirmed stop
is an explicit failure, never a success-shaped fallback.

Cancellation atomically prevents further claims and marks nonterminal tasks/attempts
cancelled. Already successful tasks and committed effects remain. Running children stop
when renewal is rejected. Completion racing cancellation is decided by workflow locking:
completed work wins if it commits first; cancelled ownership rejects later completion.
Cancellation is best-effort physical stopping, not rollback.

Shutdown stops admitting new claims, signals children, and waits a five-second grace period
for durable retryable outcomes. If the database is unavailable, expiry recovery owns the
unknown outcome. Children also watch their parent process and stop after parent death.

## Deployment and alternatives

Flyway applies new migrations; existing applied migrations are immutable. Stop older API
and worker versions before upgrade and back up important data. Default-policy normalized
requests preserve old idempotency hashes. Rolling back an older binary with newer task
policies/data is not supported; restore a compatible backup instead.

Rejected initial alternatives:

- A message broker: unnecessary before measured PostgreSQL contention justifies it.
- JPA for ownership paths: explicit JDBC makes locking and conditional updates visible.
- Threads for hard timeouts: interruption cannot forcibly stop arbitrary Java execution.
- Universal exactly-once claims: misleading without an effect-system contract.

## Verification and limitations

JUnit/Testcontainers tests exercise real PostgreSQL locks, migration from V1, concurrent
fan-in, rollback, retry bounds, stale ownership, cancellation races, actual child termination,
blocked-heartbeat deadline enforcement, graceful shutdown, and real worker death after effects.
Benchmarks must be interpreted with their recorded hardware, graph, JVM startup overhead,
worker count, and pilot-derived targets.

This is a local unauthenticated demonstration. Public deployment requires authorization,
quotas, rate/request-size limits, hardened resource isolation, operational retention policies,
and independent security review. Multi-region recovery, dynamic DAG expansion, external-effect
fencing, and optional ML workloads are not implemented.
