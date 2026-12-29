# Reliable Workflow Execution Engine

A Java workflow engine that durably schedules task DAGs, executes background work in
isolated child JVMs, and recovers from worker failures using PostgreSQL.

Built for **persistent state, concurrent execution, predictable failure handling,
and measurable recovery**.

> PostgreSQL-backed durability, DAG scheduling, retries, crash recovery, and hard timeouts,
> validated through failure-injection tests and reproducible benchmarks.

## What problem does it solve?

Background pipelines often have dependent steps that should survive API restarts,
coordinate across workers, and handle failures without silently losing work.

This engine accepts a workflow, returns its identifier immediately, and lets separate
workers execute eligible tasks. A downstream task waits for every prerequisite to succeed;
failed branches are skipped while independent branches can continue.

The included `sum`, `delay`, `flaky`, and `db_write` handlers provide reproducible workloads
for testing scheduling, retries, timeouts, and durable effects. A local handler allowlist
keeps task execution explicit and controlled.

## Features

- **DAG scheduling:** up to 100 tasks and 1,000 dependency edges; rejects invalid references,
  duplicates, and cycles before persistence.
- **Durable submissions:** atomic graph storage and database-enforced submission idempotency.
- **Concurrent workers:** transactional claims, workflow-row locking, and ownership tokens.
- **Crash recovery:** five-second leases, heartbeats, and recorded recovery of expired attempts.
- **Bounded retries:** transient/permanent failure classification, persisted exponential backoff,
  jitter, and a maximum of five attempts.
- **Hard timeouts:** an independent watchdog terminates child JVMs even when heartbeat
  database calls are blocked.
- **Cancellation and shutdown:** transactional cancellation, preserved history, and bounded
  stopping of active children.
- **Idempotent database effects:** the `db_write` example uses stable task identity across retries.
- **Inspection and observability:** workflow/attempt APIs, health checks, structured logs,
  API metrics, and separate worker metrics.
- **Failure evidence:** JUnit/Testcontainers tests, real subprocess crashes, and reproducible
  local benchmarks.

## Stack

| Area | Technology |
| --- | --- |
| Runtime and API | Java 21+, Spring Boot |
| Durable state and queue | PostgreSQL, Spring JDBC |
| Migrations | Flyway |
| Build and formatting | Maven, Spotless |
| Testing | JUnit 5, Testcontainers with real PostgreSQL |
| Observability | Micrometer, Prometheus, structured logging |
| Local deployment | Docker Compose |
| Benchmark tooling | Node.js 22+, built-in modules only |

## Quick start

For the containerized demo, install Docker with Compose and ensure its daemon is running.
Java, Maven, and Node are needed only for the corresponding host development commands.

```bash
git clone https://github.com/smy14r/reliable-workflow-execution-engine.git
cd reliable-workflow-execution-engine
docker compose up --build --wait

curl --fail --retry 20 --retry-delay 1 --retry-connrefused \
  http://localhost:8080/health/ready
```

The API is available at `http://localhost:8080`. Published ports bind to loopback.
Compose includes **local-demo credentials** for a reproducible setup.

If the default database/API ports are occupied, set `WORKFLOW_DB_PORT` and
`WORKFLOW_API_PORT` to unused ports before starting Compose, then adjust client URLs.
For host Java launches and JDK selection, see the [implementation guide](docs/implementation-guide.md).

### Submit a workflow

Two tasks can run independently; `join` waits for both:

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

A new submission returns `201 Created`, a `Location` header, and:

```json
{"id":"<workflow-uuid>","created":true}
```

Repeating the same normalized request with the same key returns the existing identifier
with `200 OK`. Reusing the key for a different request returns `409 Conflict`.

Dependencies define execution order, and each handler receives its own supplied parameters.
In this example, `join` sums its own supplied numbers after both prerequisites succeed.

### Inspect or cancel

Replace the value below with the returned workflow identifier:

```bash
WORKFLOW_ID='paste-returned-uuid'
curl "http://localhost:8080/workflows/$WORKFLOW_ID"
curl "http://localhost:8080/workflows/$WORKFLOW_ID/attempts?limit=50&offset=0"
curl -X POST "http://localhost:8080/workflows/$WORKFLOW_ID/cancel"
curl http://localhost:8080/actuator/prometheus
```

Cancellation prevents new claims and stops active execution on a best-effort basis,
while preserving completed tasks, committed effects, and attempt history.

### Scale or stop

```bash
docker compose up --build --wait --scale worker=4
docker compose port --index 1 worker 9091
docker compose down
```

Each worker executes one task at a time. Workers expose `/metrics`, `/health/live`, and
`/health/ready` on separately allocated loopback ports. `docker compose down` preserves
the database volume and its workflow history.

## Execution guarantees

| Guarantee | Behavior |
| --- | --- |
| Durable workflow state | PostgreSQL transactions persist submissions, attempts, and transitions |
| At-least-once attempts | Recovery/retry occurs only within the declared attempt budget |
| Fenced ownership | Expired or replaced owners cannot renew, complete, or write the chosen effect |
| Safe repeated database effect | `db_write` uses a unique stable task UUID; arbitrary external effects need their own contract |
| Hard execution timeout | Child JVM deadline includes startup; termination and exit confirmation are bounded |
| Best-effort cancellation | Stops further work while retaining completed tasks and committed effects |

The compatible default is **one attempt**, a **30-second timeout**, and a **100 ms retry
base**. To enable retries, supply all three policy fields on a task:

```json
{"policy":{"maxAttempts":3,"timeoutMillis":30000,"retryDelayMillis":100}}
```

Available handlers are `sum`, `delay`, `flaky`, and `db_write`. Their parameter bounds,
state transitions, error responses, and history pagination are documented in the
[implementation guide](docs/implementation-guide.md).

## Verification

For development, use JDK 21+, Maven 3.9+, and a running Docker daemon for integration tests.
Use Node.js 22+ for benchmark tooling tests.

```bash
mvn test
mvn verify
node --test scripts/benchmark.test.mjs
```

- `mvn test`: formatting checks, compilation, and unit tests.
- `mvn verify`: also packages the application and runs real PostgreSQL integration tests.
- `mvn spotless:apply`: formats Java after edits.

The latest local evidence includes **64 Java tests**, **12 benchmark-tooling tests**,
and **22 passing benchmark checks**. Tests cover concurrent claims, fan-in scheduling,
stale ownership, retry exhaustion, cancellation races, actual child termination,
worker death after an effect, and migration compatibility.

[GitHub Actions](.github/workflows/verify.yaml) verifies the project with Java 21, Node 22,
and PostgreSQL Testcontainers, retaining test reports for inspection.

## Measured local results

Each configuration ran 30 seven-task workflows: a 50 ms root, four parallel 50 ms branches,
a sum join, and a 50 ms tail.

| Workers | Workflows/second | Median completion | p95 completion |
| --- | --- | --- | --- |
| 1 | 0.490 | 31.792 s | 58.988 s |
| 2 | 0.879 | 18.136 s | 32.955 s |
| 4 | 1.235 | 13.421 s | 23.176 s |

The crash-after-effect experiment recovered in **9.046 seconds** with **two attempts and
one durable effect**. All 22 checks passed against targets recorded from a pilot before
the final run.

Increasing workers from one to four improved measured throughput by **2.52x** and reduced
p95 completion time by **60.7%**. Measurements come from one synthetic run per configuration
on an M4 Max with eight CPUs allocated to Docker Desktop, including child-JVM startup,
polling, and snapshot overhead.

See [methodology and reproduction commands](benchmarks/README.md),
[pilot-derived targets](benchmarks/targets.json), and [raw results](benchmarks/local-results.json).

## Repository layout

```text
src/main/java/com/example/workflow/   API, engine, worker, and child-JVM entry points
src/main/resources/db/migration/     Immutable Flyway migrations
src/test/java/com/example/workflow/   Unit, PostgreSQL, and process-failure tests
docs/                               Design, implementation guide, and recovery demo
scripts/                            Benchmark runner and tooling tests
benchmarks/                         Methodology, pilot, targets, and measured results
.github/workflows/                  CI verification
```

## Documentation

- [Design and guarantees](docs/design.md)
- [Detailed implementation and setup guide](docs/implementation-guide.md)
- [Crash-recovery demonstration](docs/recovery-demo.md)
- [Benchmark methodology](benchmarks/README.md)
- [Contribution guide](CONTRIBUTING.md)

## Execution and deployment model

The engine combines durable PostgreSQL state, separate API and worker processes,
trusted locally allowlisted handlers, and child-JVM execution. The included Docker Compose
setup binds published ports to loopback for local development and reproducible testing.

Use public or synthetic data with the included workloads. Public deployments require
authentication, authorization, quotas, hardened resource isolation, and an independent
security review.
