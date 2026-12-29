# Contributing

## Local prerequisites

- JDK 21+ and Maven 3.9+.
- A running Docker daemon for PostgreSQL Testcontainers.
- Node.js 22+ for benchmark tooling tests.

Follow the [project conventions](CLAUDE.md) and read the [design](docs/design.md) before
changing scheduling, ownership, effects, or process lifecycle behavior.

## Development checks

```bash
mvn spotless:apply
mvn test
mvn verify
node --test scripts/benchmark.test.mjs
```

Use focused test selectors while iterating, then run the relevant checks before submitting.
PostgreSQL integration tests must use real PostgreSQL, not H2 or SQLite.
Child lifecycle tests must retain the direct child process handle for exit assertions.
Do not identify children through optional command-line metadata: Linux may omit arguments
when the test classpath exceeds its inspection buffer.

## Change expectations

- Keep changes focused on the requested behavior.
- Add a focused regression test for changed failure semantics.
- Keep claims and completions consistent with workflow-first locking.
- Preserve stable task identity across retries and reject expired ownership.
- Add task types only through the local allowlist; never execute API-supplied code.
- Add new Flyway migrations; do not modify migrations that have already been applied.
- Update contracts, guarantees, and limitations when behavior changes.
- Do not log child protocol payloads or credentials.

Describe the behavior change, verification performed, and any remaining limitations in
the pull request. Do not claim production readiness or arbitrary exactly-once effects.

## Benchmarks and data

Run expensive Docker benchmarks separately from normal tests. Record hardware, workload,
worker count, and targets before the final measurement. Keep failures explicit and use only
public/synthetic data. See the [benchmark guide](benchmarks/README.md).

Do not commit local `.env` files, secrets, datasets, build outputs, heap dumps, or runtime logs.
Published benchmark metadata omits the machine hostname; preserve measured values when
redacting machine-specific metadata.
