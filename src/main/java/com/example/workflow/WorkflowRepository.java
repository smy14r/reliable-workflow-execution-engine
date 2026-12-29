package com.example.workflow;

import static com.example.workflow.WorkflowModels.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Repository
public class WorkflowRepository {
  private final JdbcTemplate jdbc;
  private final TransactionTemplate transactions;
  private final ObjectMapper mapper;

  public WorkflowRepository(
      JdbcTemplate jdbc, TransactionTemplate transactions, ObjectMapper mapper) {
    this.jdbc = jdbc;
    this.transactions = transactions;
    this.mapper = mapper;
  }

  public SubmissionResult submit(ValidatedSubmission submission, String key) {
    return transactions.execute(
        status -> {
          UUID workflowId = UUID.randomUUID();
          int inserted =
              jdbc.update(
                  """
                  INSERT INTO workflows (id, idempotency_key, request_hash, state)
                  VALUES (?, ?, ?, 'ready')
                  ON CONFLICT (idempotency_key) DO NOTHING
                  """,
                  workflowId,
                  key,
                  submission.requestHash());
          if (inserted == 0) {
            return jdbc.queryForObject(
                "SELECT id, request_hash FROM workflows WHERE idempotency_key = ?",
                (row, number) -> {
                  if (!submission.requestHash().equals(row.getString("request_hash"))) {
                    throw new ResponseStatusException(
                        HttpStatus.CONFLICT,
                        "Idempotency-Key has already been used for a different workflow.");
                  }
                  return new SubmissionResult(row.getObject("id", UUID.class), false);
                },
                key);
          }
          var taskIds = new HashMap<String, UUID>();
          var taskRows = new ArrayList<Object[]>();
          for (TaskDefinition task : submission.tasks()) {
            UUID taskId = UUID.randomUUID();
            taskIds.put(task.id(), taskId);
            taskRows.add(
                new Object[] {
                  taskId,
                  workflowId,
                  task.id(),
                  task.type(),
                  task.parameters().toString(),
                  task.dependencies().isEmpty() ? "ready" : "pending",
                  task.effectivePolicy().maxAttempts(),
                  task.effectivePolicy().timeoutMillis(),
                  task.effectivePolicy().retryDelayMillis()
                });
          }
          jdbc.batchUpdate(
              """
              INSERT INTO tasks (id, workflow_id, task_key, type, parameters, state,
                  max_attempts, timeout_millis, retry_delay_millis)
              VALUES (?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?)
              """,
              taskRows);
          var dependencyRows = new ArrayList<Object[]>();
          for (TaskDefinition task : submission.tasks()) {
            for (String dependency : task.dependencies()) {
              dependencyRows.add(
                  new Object[] {workflowId, taskIds.get(task.id()), taskIds.get(dependency)});
            }
          }
          if (!dependencyRows.isEmpty()) {
            jdbc.batchUpdate(
                "INSERT INTO task_dependencies (workflow_id, task_id, depends_on_id) VALUES (?, ?, ?)",
                dependencyRows);
          }
          return new SubmissionResult(workflowId, true);
        });
  }

  public WorkflowView get(UUID workflowId) {
    return jdbc.query(
        """
            SELECT w.id, w.state, w.created_at, t.task_key, t.type,
                   t.state AS task_state, t.result,
                   COALESCE((
                     SELECT json_agg(prerequisite.task_key ORDER BY prerequisite.task_key)
                     FROM task_dependencies d JOIN tasks prerequisite ON prerequisite.id = d.depends_on_id
                     WHERE d.task_id = t.id
                   ), '[]'::json) AS dependencies
            FROM workflows w JOIN tasks t ON t.workflow_id = w.id
            WHERE w.id = ? ORDER BY t.task_key
            """,
        row -> {
          if (!row.next()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Workflow not found.");
          }
          UUID id = row.getObject("id", UUID.class);
          String state = row.getString("state");
          Instant createdAt = instant(row, "created_at");
          var tasks = new ArrayList<TaskView>();
          do {
            var dependencies = new ArrayList<String>();
            json(row.getString("dependencies")).forEach(value -> dependencies.add(value.asText()));
            tasks.add(
                new TaskView(
                    row.getString("task_key"),
                    row.getString("type"),
                    row.getString("task_state"),
                    json(row.getString("result")),
                    List.copyOf(dependencies)));
          } while (row.next());
          return new WorkflowView(id, state, createdAt, List.copyOf(tasks));
        },
        workflowId);
  }

  public List<AttemptView> attempts(UUID workflowId) {
    return attempts(workflowId, 500, 0);
  }

  public List<AttemptView> attempts(UUID workflowId, int limit, int offset) {
    if (limit < 1 || limit > 500 || offset < 0 || offset > 500) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "History limit must be 1-500 and offset 0-500.");
    }
    get(workflowId);
    return jdbc.query(
        """
        SELECT a.*, t.task_key FROM attempts a JOIN tasks t ON t.id = a.task_id
        WHERE t.workflow_id = ? ORDER BY a.started_at, a.id LIMIT ? OFFSET ?
        """,
        (row, number) ->
            new AttemptView(
                row.getObject("id", UUID.class),
                row.getString("task_key"),
                row.getInt("attempt_number"),
                row.getString("owner"),
                row.getString("state"),
                instant(row, "started_at"),
                instant(row, "finished_at"),
                row.getString("error_category"),
                row.getString("error_message"),
                instant(row, "lease_expires_at")),
        workflowId,
        limit,
        offset);
  }

  public Optional<Claim> claim(String owner) {
    recoverExpired();
    return transactions.execute(
        status -> {
          // Claims and completions lock the workflow before any task or attempt.
          var workflows =
              jdbc.query(
                  """
                  SELECT w.id FROM workflows w
                  WHERE w.state IN ('ready', 'running')
                    AND EXISTS (SELECT 1 FROM tasks t WHERE t.workflow_id = w.id
                      AND t.state IN ('ready', 'retry_wait') AND t.next_eligible_at <= clock_timestamp())
                  ORDER BY w.created_at, w.id LIMIT 1 FOR UPDATE OF w SKIP LOCKED
                  """,
                  (row, number) -> row.getObject("id", UUID.class));
          if (workflows.isEmpty()) {
            return Optional.empty();
          }
          var tasks =
              jdbc.query(
                  """
                  SELECT id, workflow_id, task_key, type, parameters, attempt_count,
                      max_attempts, timeout_millis, retry_delay_millis, next_eligible_at FROM tasks
                  WHERE workflow_id = ? AND state IN ('ready', 'retry_wait')
                    AND next_eligible_at <= clock_timestamp() ORDER BY next_eligible_at, task_key
                  LIMIT 1 FOR UPDATE
                  """,
                  (row, number) ->
                      new Claim(
                          row.getObject("id", UUID.class),
                          row.getObject("workflow_id", UUID.class),
                          UUID.randomUUID(),
                          UUID.randomUUID(),
                          owner,
                          new TaskDefinition(
                              row.getString("task_key"),
                              row.getString("type"),
                              json(row.getString("parameters")),
                              List.of(),
                              new TaskPolicy(
                                  row.getInt("max_attempts"),
                                  row.getInt("timeout_millis"),
                                  row.getInt("retry_delay_millis"))),
                          row.getInt("attempt_count") + 1,
                          instant(row, "next_eligible_at")),
                  workflows.getFirst());
          if (tasks.isEmpty()) {
            return Optional.empty();
          }
          Claim claim = tasks.getFirst();
          requireOne(
              jdbc.update(
                  """
                  UPDATE tasks SET state = 'running', attempt_count = attempt_count + 1
                  WHERE id = ? AND state IN ('ready', 'retry_wait') AND attempt_count < max_attempts
                  """,
                  claim.taskId()));
          requireOne(
              jdbc.update(
                  "UPDATE workflows SET state = 'running' WHERE id = ?", claim.workflowId()));
          jdbc.update(
              """
              INSERT INTO attempts (id, task_id, attempt_number, owner, claim_token, state, lease_expires_at)
              VALUES (?, ?, ?, ?, ?, 'running', clock_timestamp() + INTERVAL '5 seconds')
              """,
              claim.attemptId(),
              claim.taskId(),
              claim.number(),
              owner,
              claim.token());
          return Optional.of(claim);
        });
  }

  public void succeed(Claim claim, JsonNode result) {
    finish(claim, "succeeded", result, null, null);
  }

  public void fail(Claim claim, String category, String message) {
    finish(claim, "failed", null, category, message);
  }

  private void finish(Claim claim, String state, JsonNode result, String category, String message) {
    transactions.executeWithoutResult(
        status -> {
          lockRunningWorkflow(claim.workflowId());
          requireOwned(claim);
          complete(claim, state, result, category, message);
        });
  }

  private void complete(
      Claim claim, String state, JsonNode result, String category, String message) {
    requireOne(
        jdbc.update(
            """
                  UPDATE attempts SET state = ?, finished_at = clock_timestamp(),
                      error_category = ?, error_message = ?
                  WHERE id = ? AND task_id = ? AND claim_token = ? AND owner = ? AND state = 'running'
                  """,
            state,
            category,
            message,
            claim.attemptId(),
            claim.taskId(),
            claim.token(),
            claim.owner()));
    if ("succeeded".equals(state) && "db_write".equals(claim.task().type())) {
      ensureEffect(claim.taskId(), result.get("value").asLong());
    }
    boolean retry =
        "failed".equals(state)
            && List.of("transient", "timeout", "lease_expired", "shutdown").contains(category)
            && claim.number() < claim.task().effectivePolicy().maxAttempts();
    long delay = 0;
    if (retry) {
      long base =
          Math.min(
              30000L,
              claim.task().effectivePolicy().retryDelayMillis() * (1L << (claim.number() - 1)));
      delay = Math.min(30000L, base + ThreadLocalRandom.current().nextLong(base / 4 + 1));
    }
    requireOne(
        jdbc.update(
            """
                  UPDATE tasks SET state = ?, result = ?::jsonb,
                      next_eligible_at = clock_timestamp() + (? * INTERVAL '1 millisecond')
                  WHERE id = ? AND workflow_id = ? AND state = 'running'
                  """,
            retry ? "retry_wait" : state,
            result == null ? null : result.toString(),
            delay,
            claim.taskId(),
            claim.workflowId()));
    scheduleDependents(claim.workflowId());
  }

  public boolean heartbeat(Claim claim) {
    return java.util.Objects.requireNonNull(
        transactions.execute(
            status -> {
              var workflows =
                  jdbc.query(
                      "SELECT id FROM workflows WHERE id = ? AND state = 'running' FOR UPDATE",
                      (row, number) -> row.getObject("id", UUID.class),
                      claim.workflowId());
              if (workflows.isEmpty()) return false;
              return jdbc.update(
                      """
          UPDATE attempts SET lease_expires_at = clock_timestamp() + INTERVAL '5 seconds'
          WHERE id = ? AND task_id = ? AND owner = ? AND claim_token = ?
            AND state = 'running' AND lease_expires_at > clock_timestamp()
          """,
                      claim.attemptId(),
                      claim.taskId(),
                      claim.owner(),
                      claim.token())
                  == 1;
            }));
  }

  public int recoverExpired() {
    Integer recovered =
        transactions.execute(
            status -> {
              var workflows =
                  jdbc.query(
                      """
          SELECT w.id FROM workflows w WHERE w.state = 'running'
            AND EXISTS (SELECT 1 FROM attempts a JOIN tasks t ON t.id = a.task_id
                WHERE t.workflow_id = w.id AND a.state = 'running' AND a.lease_expires_at <= clock_timestamp())
          ORDER BY w.created_at, w.id LIMIT 1 FOR UPDATE OF w SKIP LOCKED
          """,
                      (row, number) -> row.getObject("id", UUID.class));
              int count = 0;
              for (UUID workflowId : workflows) {
                var claims =
                    jdbc.query(
                        """
            SELECT a.id AS attempt_id, a.owner, a.claim_token, a.attempt_number, t.*
            FROM attempts a JOIN tasks t ON t.id = a.task_id
            WHERE t.workflow_id = ? AND a.state = 'running' AND a.lease_expires_at <= clock_timestamp()
            ORDER BY t.task_key FOR UPDATE OF a, t
            """,
                        (row, number) ->
                            new Claim(
                                row.getObject("id", UUID.class),
                                workflowId,
                                row.getObject("attempt_id", UUID.class),
                                row.getObject("claim_token", UUID.class),
                                row.getString("owner"),
                                new TaskDefinition(
                                    row.getString("task_key"),
                                    row.getString("type"),
                                    json(row.getString("parameters")),
                                    List.of(),
                                    new TaskPolicy(
                                        row.getInt("max_attempts"),
                                        row.getInt("timeout_millis"),
                                        row.getInt("retry_delay_millis"))),
                                row.getInt("attempt_number"),
                                instant(row, "next_eligible_at")),
                        workflowId);
                for (Claim claim : claims) {
                  complete(
                      claim,
                      "failed",
                      null,
                      "lease_expired",
                      "Worker lease expired; execution outcome is unknown.");
                  count++;
                }
              }
              return count;
            });
    return java.util.Objects.requireNonNull(recovered);
  }

  public void recordEffect(Claim claim, long value) {
    transactions.executeWithoutResult(
        status -> {
          lockRunningWorkflow(claim.workflowId());
          requireOwned(claim);
          ensureEffect(claim.taskId(), value);
        });
  }

  private void ensureEffect(UUID taskId, long value) {
    jdbc.update(
        "INSERT INTO task_effects (task_id, value) VALUES (?, ?) ON CONFLICT (task_id) DO NOTHING",
        taskId,
        value);
    Long recorded =
        jdbc.queryForObject("SELECT value FROM task_effects WHERE task_id = ?", Long.class, taskId);
    if (recorded == null || recorded.longValue() != value) {
      throw new IllegalStateException("Idempotent task effect conflicts with an existing value.");
    }
  }

  public WorkflowView cancel(UUID workflowId) {
    return transactions.execute(
        status -> {
          var states =
              jdbc.query(
                  "SELECT state FROM workflows WHERE id = ? FOR UPDATE",
                  (row, number) -> row.getString("state"),
                  workflowId);
          if (states.isEmpty())
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Workflow not found.");
          if (List.of("succeeded", "failed", "cancelled").contains(states.getFirst()))
            return get(workflowId);
          jdbc.update(
              """
          UPDATE attempts a SET state = 'cancelled', finished_at = clock_timestamp()
          FROM tasks t WHERE t.id = a.task_id AND t.workflow_id = ? AND a.state = 'running'
          """,
              workflowId);
          jdbc.update(
              "UPDATE tasks SET state = 'cancelled' WHERE workflow_id = ? AND state IN ('pending','ready','running','retry_wait')",
              workflowId);
          requireOne(
              jdbc.update("UPDATE workflows SET state = 'cancelled' WHERE id = ?", workflowId));
          return get(workflowId);
        });
  }

  private void lockRunningWorkflow(UUID id) {
    var workflows =
        jdbc.query(
            "SELECT id FROM workflows WHERE id = ? AND state = 'running' FOR UPDATE",
            (row, number) -> row.getObject("id", UUID.class),
            id);
    if (workflows.size() != 1) throw new LeaseLostException();
  }

  private void requireOwned(Claim claim) {
    var attempts =
        jdbc.query(
            """
        SELECT a.id FROM attempts a JOIN tasks t ON t.id = a.task_id
        WHERE a.id = ? AND a.task_id = ? AND a.owner = ? AND a.claim_token = ?
          AND a.state = 'running' AND a.lease_expires_at > clock_timestamp()
          AND t.workflow_id = ? AND t.state = 'running'
        FOR UPDATE OF a
        """,
            (row, number) -> row.getObject("id", UUID.class),
            claim.attemptId(),
            claim.taskId(),
            claim.owner(),
            claim.token(),
            claim.workflowId());
    if (attempts.size() != 1) throw new LeaseLostException();
  }

  private void scheduleDependents(UUID workflowId) {
    int skipped;
    do {
      skipped =
          jdbc.update(
              """
              UPDATE tasks t SET state = 'skipped'
              WHERE t.workflow_id = ? AND t.state = 'pending'
                AND EXISTS (
                  SELECT 1 FROM task_dependencies d JOIN tasks prerequisite ON prerequisite.id = d.depends_on_id
                  WHERE d.task_id = t.id AND prerequisite.state IN ('failed', 'skipped')
                )
              """,
              workflowId);
    } while (skipped > 0);
    jdbc.update(
        """
        UPDATE tasks t SET state = 'ready', next_eligible_at = clock_timestamp()
        WHERE t.workflow_id = ? AND t.state = 'pending'
          AND NOT EXISTS (
            SELECT 1 FROM task_dependencies d JOIN tasks prerequisite ON prerequisite.id = d.depends_on_id
            WHERE d.task_id = t.id AND prerequisite.state <> 'succeeded'
          )
        """,
        workflowId);
    requireOne(
        jdbc.update(
            """
            UPDATE workflows w SET state = CASE
              WHEN EXISTS (
                SELECT 1 FROM tasks t WHERE t.workflow_id = w.id
                  AND t.state IN ('pending', 'ready', 'running', 'retry_wait')
              ) THEN 'running'
              WHEN EXISTS (
                SELECT 1 FROM tasks t WHERE t.workflow_id = w.id AND t.state IN ('failed', 'skipped')
              ) THEN 'failed'
              ELSE 'succeeded'
            END
            WHERE w.id = ? AND w.state = 'running'
            """,
            workflowId));
  }

  private void requireOne(int updated) {
    if (updated != 1) {
      throw new IllegalStateException("Durable state update rejected: ownership or state changed.");
    }
  }

  private JsonNode json(String value) {
    if (value == null) {
      return null;
    }
    try {
      return mapper.readTree(value);
    } catch (JsonProcessingException exception) {
      throw new IllegalStateException("Stored task JSON is invalid.", exception);
    }
  }

  private Instant instant(ResultSet row, String column) throws SQLException {
    var timestamp = row.getTimestamp(column);
    return timestamp == null ? null : timestamp.toInstant();
  }
}
