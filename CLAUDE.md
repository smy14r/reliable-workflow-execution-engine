# Project conventions

- Java 21-compatible code, Spring Boot, and standard Maven source/test directories.
- Use Spring JDBC and explicit PostgreSQL transactions for durable state transitions.
- Flyway migrations belong in `src/main/resources/db/migration/`; do not edit applied migrations.
- Use JUnit 5; PostgreSQL integration tests use Testcontainers, not H2 or SQLite.
- `mvn test` runs unit tests; `mvn verify` also runs PostgreSQL integration tests.
- `mvn spotless:apply` formats Java; `mvn verify` checks formatting.
- Keep API and worker entry points separate, sharing the core engine package.
- Never execute API-supplied code or commands. Add task types only through the local allowlist.
- Current implementation includes DAG scheduling, leases/recovery, bounded retries, idempotent
  database effects, cancellation, and child-JVM hard timeouts, backed by failure tests.
- Promise at-least-once attempts, not arbitrary exactly-once effects. Preserve stable task
  identity across retries and reject expired ownership on heartbeat, completion, and effects.
- Claims and completions lock the workflow row before task/attempt updates; handlers run outside
  those transactions. Readiness, transitive skipping, and workflow status change atomically.
- Keep task handlers locally allowlisted. Child protocol uses stdin for trusted task data;
  never pass database passwords as command-line arguments or log protocol payloads.
