# Implementation guide

Detailed setup, contracts, reliability semantics, and the original engineering delivery guide.
For the project overview and quick start, see the [repository README](../README.md).

## Goal

Build a backend service that executes dependent background tasks and recovers predictably from failures.

Demonstrate software-engineering depth through persistent state, concurrency control, explicit failure semantics, automated tests, and measured performance. Optionally use existing ML evaluation scripts as workloads after the core engine works.

The core engine supports bounded DAG scheduling, leases and crash recovery, retries,
child-JVM timeouts, and cancellation. This remains a local reliability demonstration,
not a production service or a universal exactly-once executor.

## Current milestone

Implemented:

- A Java 21-compatible Spring Boot API and a separate worker entry point.
- PostgreSQL storage with Flyway migrations from an empty database or the single-task schema.
- Validated DAG submissions and database-enforced submission idempotency.
- Atomic task claims using `FOR UPDATE SKIP LOCKED`, with one active task per worker.
- Durable dependency readiness: a task runs only after all prerequisites succeed.
- Transitive skipping of failed branches while independent branches continue.
- Locally allowlisted `sum`, `delay`, `flaky`, and `db_write` handlers, durable results, and attempt history.
- Ownership-token checks and atomic task/attempt/workflow completion and dependency scheduling.
- Five-second leases, heartbeat renewal, expired-attempt recovery, and bounded retries with backoff/jitter.
- Child-JVM isolation, independent deadline enforcement, best-effort cancellation, and graceful shutdown.
- A transactional, idempotent database effect keyed by stable logical task identity.
- Explicit API errors, database readiness, structured logs, API metrics, and worker metrics.
- Unit tests and real PostgreSQL integration tests, including concurrent submissions/claims,
  concurrent fan-in completion, transitive skips, completion/scheduling rollback, schema upgrades,
  a fresh worker JVM, database interruption, actual worker crashes after effects, timeouts,
  cancellation races, stale ownership rejection, and shutdown.

See [design and guarantees](design.md) and the [crash-recovery demonstration](recovery-demo.md).
The optional ML workflow is not implemented. Public authentication/authorization, resource quotas,
multi-region execution, and general external-effect fencing remain out of scope.

### Prerequisites and verification

- JDK 21 or newer for both Maven and the `java` command.
- Maven 3.9 or newer.
- Docker with a running daemon, including for Testcontainers integration tests.

```bash
java -version
mvn -version
mvn test             # formatting checks, compilation, and unit tests
mvn verify           # also packages the application and runs PostgreSQL integration tests
mvn spotless:apply   # format Java after editing
```

Maven and your shell may select different JDKs. On macOS with Homebrew's unversioned
`openjdk` already installed, you can select that JDK for both:

```bash
export JAVA_HOME="$(brew --prefix openjdk)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
```

### Run locally

Run the API, worker, and database together:

```bash
docker compose up --build --wait
```

The API is at `http://localhost:8080`. Published ports bind to loopback only. If those
ports are occupied, use `WORKFLOW_DB_PORT=55432 WORKFLOW_API_PORT=18080 docker compose up --build --wait`
and adjust client URLs. The credentials in Compose are public local-demo values, not production secrets.

Alternatively, run Java on the host after selecting a JDK 21+:

```bash
docker compose up -d --wait postgres
mvn package
java -jar target/reliable-workflow-execution-engine-0.1.0-SNAPSHOT.jar
```

In another terminal, using the same JDK:

```bash
java -jar target/reliable-workflow-execution-engine-0.1.0-SNAPSHOT.jar --app.mode=worker
```

Add `--worker.once=true` to claim at most one task and exit. A worker exposes only health
and metrics on a separate local HTTP server, not the workflow API. Idle workers poll every
500 ms; `--worker.poll-millis` accepts 50-60000.
`WorkerApplication` is also available as a separate main class for IDE launches.
Database or durable-update failures stop the worker rather than pretending it completed work.
To run several workers on the host, give each a different `--worker.metrics-port`, or use
`--worker.metrics-port=0` for automatic allocation. Compose automatically allocates loopback
worker metrics ports; `docker compose port worker 9091 --index 1` shows the first worker's port.
For example, `docker compose up --build --wait --scale worker=4` starts four workers.

Configure host database access using `WORKFLOW_DB_URL`, `WORKFLOW_DB_USER`, and
`WORKFLOW_DB_PASSWORD`. For example, a database published on port 55432 needs
`WORKFLOW_DB_URL=jdbc:postgresql://localhost:55432/workflow` in both host processes.
Flyway applies migrations at API/worker startup. `docker compose down` stops the local
deployment while preserving its database volume; do not remove the volume if you need its history.

When upgrading an older version, stop the old API and workers before starting the new
version (`docker compose down`, then `docker compose up --build --wait` for Compose).
The `V2` and `V3` migrations preserve existing workflows, tasks, attempts, and idempotency hashes.
Existing tasks retain their one-attempt policy. Existing running attempts get an initial
five-second lease during upgrade; exhausted unknown outcomes become recorded failures rather
than being silently rerun. Do not edit applied migrations. Back up a database with important
history first; rolling back to an older binary after accepting new policies is not supported.

### Submit and inspect

```bash
curl -i http://localhost:8080/workflows \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-sum-1' \
  -d '{"tasks":[{"id":"sum-1","type":"sum","parameters":{"numbers":[1,2,3]},"dependencies":[]}]}'
```

A new submission returns `201 Created`, a `Location` header, and
`{"id":"<workflow-uuid>","created":true}`. Repeating the same normalized request and key
returns `200 OK` with the same identifier and `created:false`. A changed request with the
same key returns `409 Conflict`. Omitting `dependencies` is equivalent to an empty array.
Task order and dependency order do not change submission identity; changing parameters, edges,
or effective execution policy does. An explicit default policy is equivalent to omitting it.

For a DAG with two independent roots and a task that waits for both:

```bash
curl -i http://localhost:8080/workflows \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-dag-1' \
  -d '{
    "tasks": [
      {"id":"left","type":"sum","parameters":{"numbers":[1,2]}},
      {"id":"right","type":"sum","parameters":{"numbers":[3,4]}},
      {"id":"join","type":"sum","parameters":{"numbers":[5,6]},"dependencies":["left","right"]}
    ]
  }'
```

`left` and `right` start `ready`; `join` starts `pending`. Independent tasks may execute
concurrently on separate workers. `join` becomes `ready` only after both roots succeed.
Dependencies express execution ordering only: results are not automatically passed to downstream
tasks; `join` still sums its own supplied parameters.

Set `WORKFLOW_ID` to the returned identifier:

```bash
WORKFLOW_ID=replace-with-returned-id
curl "http://localhost:8080/workflows/$WORKFLOW_ID"
curl "http://localhost:8080/workflows/$WORKFLOW_ID/attempts"
curl http://localhost:8080/health/live
curl http://localhost:8080/health/ready
curl http://localhost:8080/actuator/prometheus
```

Workflow inspection returns `id`, `state`, `createdAt`, and `tasks`. Each task has its
submitted `id`, `type`, `state`, and a nullable `result`; successful `sum` execution returns
`{"sum":6}`. Each task also exposes its `dependencies`; tasks are returned in identifier order.
Attempt inspection returns an array containing attempt `id`, `taskId`, `number`,
`owner`, `state`, `startedAt`, nullable `finishedAt`, `errorCategory`, `errorMessage`, and `leaseExpiresAt`.
History queries return at most 500 rows, covering 100 tasks with five attempts each.
Use `?limit=50&offset=0` for pagination (`limit` 1-500, `offset` 0-500).
Skipped tasks have no execution attempt.

Current contract:

- A workflow contains 1-100 tasks and at most 1000 dependency edges, with at most 99 dependencies per task.
- Duplicate task ids, duplicate dependencies, unknown dependency ids, self-dependencies, cycles,
  unknown request fields, and unsupported task types are rejected before persistence.
- Task identifiers use 1-64 ASCII letters, digits, `.`, `_`, `:`, or `-`.
- A required `Idempotency-Key` uses the same characters, with a length of 1-128.
- `sum` parameters contain only `numbers`: 1-1000 integers, each between -1000000 and 1000000.
- Root task states are `ready -> running -> succeeded|failed`, with `retry_wait` between
  eligible retries. Other tasks start `pending`,
  become `ready` after all prerequisites succeed, or become `skipped` if any prerequisite fails
  or is skipped.
- Workflow states are `ready -> running -> succeeded|failed`, or `cancelled`. A workflow remains `running`
  while any task is nonterminal, allowing independent branches to finish after another branch
  fails. When all tasks are terminal, it succeeds only if every task succeeded.
- Claims and completions briefly lock the workflow row before task/attempt changes, serializing
  scheduling updates within a workflow. Handlers run after the claim transaction commits;
  independent task execution is not serialized by that lock. This favors simple correctness
  over maximum scheduling throughput.
- Transient failures, timeouts, lease expiry, and shutdown retry only within the task's declared
  policy. Permanent failures never retry. Submission validation happens
  before persistence, and a success log/counter follows confirmed durable completion.
- Invalid requests return `400`, missing workflows return `404`, and unavailable database
  operations return `503`. Errors have the shape `{"code":"...","message":"..."}`.
- `POST /workflows/{id}/cancel` returns workflow inspection with the current terminal outcome.
  It preserves completed tasks and effects and prevents new claims. This is an unauthenticated
  local demo, not a production service.

### Policies and additional handlers

An optional task `policy` contains all three integer fields:

```json
{"maxAttempts":3,"timeoutMillis":30000,"retryDelayMillis":100}
```

Omitting it preserves the old policy: one attempt, a 30000 ms timeout, and a 100 ms retry
base (unused with one attempt). Bounds are 1-5 attempts, 100-60000 ms timeouts, and
50-5000 ms retry bases. Backoff doubles per failed attempt, adds up to 25% jitter, and
caps the recorded delay at 30000 ms. Retry eligibility is persisted in PostgreSQL.

| Handler | Parameters | Result |
| --- | --- | --- |
| `sum` | `numbers`, as bounded above | `{"sum":6}` |
| `delay` | `millis`: 0-60000 | `{"delayedMillis":50}` |
| `flaky` | `failUntilAttempt`: 0-5 | Transient failures through that attempt; then `{"attempt":2}` |
| `db_write` | `value`: -1000000..1000000; optional `afterEffectMillis`: 0-60000 | `{"value":7}` |

`db_write` commits a unique effect under current ownership before returning. The optional
post-effect delay is a controlled crash-injection window, not user-supplied code.
Completion ensures the same effect and terminal state in one transaction. Retried attempts
reuse the stable task UUID, so this chosen effect is not duplicated. This does not make
arbitrary external systems exactly-once.

Each attempt runs in a locally allowlisted child JVM with `-Xmx64m`. The wall-clock deadline
includes JVM startup. A watchdog forcibly stops the child at that deadline independently
of database heartbeat latency; the supervisor then reaps it before recording an outcome.
Cancellation is observed through ownership checks, normally within the 500 ms heartbeat
interval plus database/termination latency. Child termination uses a 250 ms graceful
signal window and a bounded three-second forced-exit wait. If stopping cannot be confirmed,
the failure is explicit and durable recovery decides the outcome.

Leases are five seconds, renewed every 500 ms. Workers reconcile expired attempts before
each claim, one workflow per short recovery transaction. Both renewal and completion reject
an already expired lease, even before another worker recovers it. If the parent worker dies,
its child watches parent exit and stops; effects still require their own idempotency/fencing.
Shutdown stops new claims and allows five seconds to record a retryable `shutdown` outcome.
If persistence cannot confirm that update, lease recovery handles the unknown outcome.

### Observability

- API: `/actuator/prometheus`, `/health/live`, `/health/ready`.
- Worker: `/metrics`, `/health/live`, `/health/ready` on its separately allocated metrics port.
- Durable gauges: `workflow_queue_depth{state}`, `workflow_queue_oldest_eligible_age_seconds`,
  `workflow_attempt_count{state}`, `workflow_attempt_failure_count{category}`, `workflow_effects`,
  and `workflow_completion_mean_latency_seconds` (terminal workflows with recorded attempts).
- Worker-local instruments: `workflow_attempts_total{outcome}`, `workflow_active_execution`,
  `workflow_queue_wait_seconds*`, and `workflow_execution_duration_seconds*`.

Durable gauges query PostgreSQL; sum worker-local counters across workers, but do not sum
replicated durable gauges. Identifiers belong in structured logs, not metric labels.
Process, HTTP, and database-pool instruments provide resource context. Metrics are not
a substitute for inspecting durable attempt history.

### Benchmarks

The benchmark runner uses Node.js 22+ built-ins and an isolated Docker Compose project.
It builds the current source, publishes automatic loopback ports, waits for API/worker
readiness, compares fixed DAG workloads across worker counts, and cleans up only its own
containers, network, and synthetic database.

```bash
node --test scripts/benchmark.test.mjs
node scripts/benchmark.mjs --pilot --output benchmarks/pilot.json
```

See [benchmark methodology and commands](../benchmarks/README.md) for pilot-derived targets,
final comparisons, resource samples, and the real lease-expiry recovery experiment.
Failed runs are recorded explicitly; no older image or invented measurement substitutes for
a failed build. Throughput and recovery results apply only to the recorded local workload
and hardware, not arbitrary scale or production readiness.

The recorded local comparison used 30 workflows per configuration, each with a 50 ms root,
four parallel 50 ms branches, one sum join, and a 50 ms tail:

| Workers | Workflows/second | Median completion | p95 completion |
| --- | --- | --- | --- |
| 1 | 0.490 | 31.792 s | 58.988 s |
| 2 | 0.879 | 18.136 s | 32.955 s |
| 4 | 1.235 | 13.421 s | 23.176 s |

The real crash-after-effect recovery took 9.046 s: the expired first attempt was retained,
the second succeeded, and the durable effect count stayed at one. All 22 pilot-derived
checks passed. See [pilot](../benchmarks/pilot.json), [pre-recorded targets](../benchmarks/targets.json),
and [final results](../benchmarks/local-results.json) for queue/execution latency, resource
snapshots, hardware, and exact acceptance criteria.

These are single local runs on an M4 Max with eight CPUs allocated to Docker Desktop.
Child-JVM startup, polling, and finite batch sizes affect the results. Resource snapshots
are not averages or peaks, and these observations are not production SLOs or a linear-scaling claim.

### CI

[The verification workflow](../.github/workflows/verify.yaml) uses Java 21 and Maven `verify`
with real PostgreSQL Testcontainers. It also runs the Node 22 benchmark tooling tests and
retains test reports. Local verification passed 64 Maven tests and 12 Node tooling tests.
The GitHub Actions configuration is supplied, but remote CI has not been executed; the
workspace must first be published to a GitHub repository with Actions enabled.

### Engineering summary

The implemented scope covers API contracts, durable graph storage, PostgreSQL queue/locking,
explicit ownership and retry semantics, child-process supervision, an idempotent effect,
failure-injection tests, and operational instrumentation. The main trade-offs are
per-workflow transactional serialization, per-attempt JVM startup overhead, and one database
instead of early infrastructure decomposition. External effect contracts and public-service
hardening remain intentionally separate responsibilities.

## Core questions

1. Can submitted workflows survive API and worker restarts?
2. Can concurrent workers claim work without corrupting task state?
3. What happens when a worker crashes before or after performing a task's effect?
4. Can retries, timeouts, and cancellation operate without silently losing work?
5. What reliability and throughput can the implementation demonstrate under a documented workload?

## Recommended stack

- Java 21 or newer and Spring Boot for the API.
- PostgreSQL as the durable source of truth and initial job queue.
- Spring JDBC for explicit SQL and transaction control, and Flyway for migrations.
- Separate API and worker entry points sharing the same core code in one Maven project.
- JUnit 5 for unit tests and Testcontainers with real PostgreSQL for integration tests.
- Maven for builds and Spotless for formatting checks.
- Docker Compose for reproducible local deployment.
- Structured logging and Micrometer metrics exposed through Spring Boot Actuator.

Keep the first version to one API service, workers, and one database. A PostgreSQL-backed queue avoids introducing Redis or a message broker before it is necessary.

The current milestone uses this stack. Begin with a CLI/API, not a web dashboard.

## 1. Define a bounded first version

Support:

- User-submitted workflows containing a directed acyclic graph (DAG) of tasks.
- Dependencies that must succeed before a task becomes runnable.
- A fixed allowlist of task types with validated JSON parameters.
- Durable workflow, task, and attempt history.
- Configurable worker concurrency within a documented limit.
- Bounded retries with backoff.
- Execution timeouts, cancellation, and crash recovery.
- Status inspection through API endpoints.

Start with synthetic tasks: bounded computation, controlled transient failure, and a transactional database write. Do not accept arbitrary Java code, shell commands, class names, JARs, or executable uploads from API callers.

Do not add recurring schedules, multi-region execution, dynamic DAG expansion, or an agent framework to the first version.

## 2. Specify the contracts before coding

Write down and test:

- Workflow and task identifiers.
- Task parameter and result schemas.
- Allowed dependencies and maximum graph size.
- Maximum parameter size, attempt count, timeout, and concurrency.
- Task state transitions and terminal states.
- Retryable versus permanent failures.
- Cancellation and dependency-failure behavior.
- Submission-idempotency rules.

Reject duplicate task identifiers, unknown dependencies, cycles, unsupported task types, and invalid parameters before persisting a workflow.

Use an explicit state model, for example:

- `pending`: dependencies are not all successful.
- `ready`: eligible to be claimed.
- `running`: owned by a worker with an active lease.
- `retry_wait`: eligible for another attempt after a recorded time.
- `succeeded`, `failed`, `cancelled`, and `skipped`: terminal outcomes.

An exhausted or permanently failed task should cause its dependent tasks to become skipped. Independent branches may continue. Define aggregate workflow status consistently, including cancellation.

## 3. Design durable storage

Start with tables for:

- Workflows and submission-idempotency keys.
- Tasks, parameters, state, and next eligible execution time.
- Dependency edges.
- Attempts, including owner, claim token, lease expiry, timestamps, and errors.
- Small results or artifact references.

Use foreign keys, uniqueness constraints, and transactions to enforce invariants. Keep related state transitions atomic.

Store state in PostgreSQL, not only in worker memory. Persist a workflow and all its tasks/dependencies in one transaction.

For repeated submissions with an idempotency key:

- Return the original workflow for the same normalized request.
- Return an explicit conflict if the key is reused for a different request.
- Enforce uniqueness in the database so concurrent requests cannot create duplicates.

Provide migrations from an empty database and document how upgrades are applied.

## 4. Implement one-task execution end to end

Begin with this vertical slice:

1. Submit a valid workflow through the API.
2. Persist it.
3. Claim a ready task.
4. Run an allowlisted handler.
5. Record its result and terminal state.
6. Retrieve workflow and attempt status.

Use local synthetic data and bounded handlers. Return structured API errors for invalid input, conflicts, and unavailable persistence.

Use Spring JDBC for the claim and ownership-update paths so SQL locking and transaction boundaries remain explicit.

Verify that restarting the API does not lose submitted work before adding scheduling complexity.

## 5. Add dependency scheduling and concurrent claims

Use short PostgreSQL transactions and row locking, such as `FOR UPDATE SKIP LOCKED`, to claim eligible work.

- Claim only tasks whose dependencies are successful and whose retry delay has elapsed.
- Atomically assign ownership, create an attempt, and mark the task running.
- Commit before executing the handler; do not hold a database transaction open for the task's entire runtime.
- Make dependency readiness durable, with recovery reconciliation if needed.
- Bound worker concurrency and avoid busy polling.

Test multiple workers competing for the same ready tasks.

Row locking prevents conflicting claims during a transaction; it does not by itself solve stale workers or repeated execution after a crash.

## 6. Implement leases and crash recovery

- Give each claim a lease expiry and a unique claim token or monotonic attempt generation.
- Renew ownership through heartbeats while the task is running.
- Recover expired attempts and apply the declared retry policy.
- Require the current ownership token on heartbeat, completion, and failure updates.
- Reject late completion from an old worker after another attempt has taken ownership.

If a worker cannot renew its lease, it must not assume it still owns the task. Stop its child execution where possible and let durable recovery decide the outcome.

An expired worker may still physically be running. Ownership checks protect engine state, but external effects need their own idempotency or fencing mechanism.

## 7. Handle retries and task effects honestly

The initial engine should promise **at-least-once execution attempts**, not universal exactly-once execution.

Classify failures:

- Transient: retry within the bounded policy.
- Permanent: fail without unnecessary retries.
- Unknown worker outcome: recover according to lease and retry rules.

Persist error category, attempt number, retry time, and diagnostic details. Use bounded exponential backoff with jitter and preserve failed attempt history.

Use a stable logical task identifier as the effect-idempotency key across retries, not the changing attempt identifier.

Demonstrate a safe transactional database effect using a unique key. Where the effect and completion share PostgreSQL, they can be committed together under valid ownership.

Document that arbitrary external systems cannot be made exactly-once by the engine alone. Never hide a crash-after-effect ambiguity behind a successful status.

## 8. Add timeouts, cancellation, and shutdown

Execute handlers in child JVM processes launched through `ProcessBuilder` so bounded timeouts can terminate execution rather than merely stop waiting for it. Select the handler from the local allowlist, not an API-supplied class name or command.

Java threads, including virtual threads, are not a hard-timeout mechanism. `Future.cancel(true)` requests interruption but cannot reliably stop a handler that ignores it.

- Request termination of timed-out children, escalate to `Process.destroyForcibly()` after a bounded grace period, and wait for exit to reap them.
- Record a timeout outcome and apply the declared retry policy.
- On workflow cancellation, prevent new claims and cancel pending/retry-wait tasks.
- Signal running attempts, then terminate them if a documented grace period expires.
- Resolve completion-versus-cancellation races transactionally.
- On worker shutdown, stop new claims and handle active attempts through the documented grace/lease policy.

Define cancellation as best-effort stopping, not rollback of completed effects. Completed tasks retain their history; cancellation must not erase successful work or leave the workflow permanently running.

A local allowlist is not a security sandbox. Do not use this design to execute untrusted user code.

## 9. Expose a minimal API

Proposed endpoints:

- `POST /workflows`: validate and submit a workflow.
- `GET /workflows/{id}`: inspect workflow and task states.
- `GET /workflows/{id}/attempts`: inspect execution history.
- `POST /workflows/{id}/cancel`: request cancellation.
- `GET /health/live`: process liveness.
- `GET /health/ready`: readiness, including database access.

Document requests, responses, status codes, and idempotency-key behavior. Bound or paginate history responses.

Keep the initial deployment local-only. Before exposing it publicly, add authentication, authorization, rate limits, and resource quotas; do not present an unauthenticated local demo as production-ready.

## 10. Add observability

Include workflow, task, attempt, and worker identifiers in structured logs. Do not log credentials or unnecessary task payloads.

Measure:

- Queue depth and oldest eligible-task age.
- Queue wait time and execution duration.
- Workflow completion latency.
- Attempt success, failure, retry, and timeout counts.
- Lease expiry and recovery counts.
- Active execution count.

Avoid unbounded per-task identifiers as metric labels. Use identifiers in logs for diagnosis instead.

Database failures and failed state updates must be visible. Do not report success when durable completion has not been confirmed.

## 11. Prove the failure behavior

Use JUnit 5 and a real PostgreSQL instance managed by Testcontainers for integration tests; SQLite or H2 does not establish PostgreSQL locking behavior.

Focused scenarios:

1. A dependent task never starts before all prerequisites succeed.
2. Concurrent duplicate submissions create one workflow.
3. Multiple workers cannot validly own the same attempt.
4. A transient failure retries; a permanent failure does not.
5. Exhausted retries skip dependent tasks while independent branches finish.
6. A crashed worker's expired lease is recovered.
7. A stale worker cannot commit completion after ownership changes.
8. A crash after a transactional effect does not duplicate that effect on retry.
9. Timeout stops the child and leaves a recoverable, recorded outcome.
10. Cancellation races do not leave orphaned running tasks.
11. Database interruption cannot produce a false success response.
12. Restarted services can finish previously submitted workflows.

Use explicit synchronization and controlled clocks where practical instead of fragile sleep-based tests. Record actual subprocess failures, not only mocked exceptions.

Run Maven compilation, unit tests, integration tests, and Spotless formatting checks in CI. Add Java static-analysis checks as the relevant behavior is implemented rather than inventing a large framework first.

## 12. Benchmark under a documented workload

Use fixed synthetic workflows with stated task duration and DAG shape.

Compare one worker with increasing worker counts, recording:

- Completed tasks and workflows per second.
- Median and p95 queue wait and completion latency.
- CPU, memory, and database connection usage.
- Recovery time after a deliberately killed worker.
- Observed duplicate attempts and duplicate effects separately.

Set measurable performance targets before the final benchmark, based on a pilot and the available hardware. Record hardware, task mix, graph size, concurrency, and run duration.

Do not claim scalability from a single happy-path demonstration or promise arbitrary throughput numbers.

## Optional AI/ML connection

After the engine passes its reliability tests, run a workflow such as:

1. Validate a small public evaluation dataset.
2. Run a fixed model-evaluation command through an allowlisted handler.
3. Aggregate metrics.
4. Save a versioned report.

Use tiny fixtures for CI and CPU-only smoke tests. GPU training should not become a requirement for testing the engine.

For artifact writes, use controlled paths, temporary output followed by atomic publication where supported, and stable task identities. Demonstrate recovery without overwriting unrelated runs.

## Final deliverables

- A working Java API and worker application sharing the core engine code.
- Reproducible local deployment and setup commands.
- Database migrations and documented contracts.
- Unit, integration, and failure-injection tests.
- CI with Java compilation, formatting/static-analysis checks, and tests.
- A short design document explaining guarantees and rejected alternatives.
- Logs, metrics, and measured benchmark results.
- A crash-recovery demonstration and incident-style explanation.
- An optional ML evaluation workflow.
- A project summary explaining personal contributions, trade-offs, and limitations.

Use public or synthetic data only. Keep secrets, downloaded datasets, large artifacts, and local runtime files out of source control.

## Definition of done

The project is complete when durable workflows run through the API and workers, dependency and ownership invariants survive demonstrated failures, retries do not duplicate the chosen idempotent effect, cancellation/timeouts have tested semantics, and another person can reproduce the tests and benchmark.

Document limitations rather than claiming production readiness or universal exactly-once behavior.

## Suggested execution order

1. Contracts, state model, schema, and one-task vertical slice.
2. Dependency scheduling and concurrent worker claims.
3. Leases, stale-owner rejection, retries, and idempotent effects.
4. Timeouts, cancellation, and restart recovery.
5. Integration/failure tests, observability, and CI.
6. Reproducible deployment, benchmarks, and optional ML workload.

Do not begin with Kubernetes, multiple brokers, a dashboard, or microservice decomposition. Add infrastructure only when a measured requirement justifies it.
