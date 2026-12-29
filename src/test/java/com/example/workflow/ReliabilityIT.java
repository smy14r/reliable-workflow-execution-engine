package com.example.workflow;

import static com.example.workflow.WorkflowModels.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Testcontainers
class ReliabilityIT {
  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine");

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry properties) {
    properties.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    properties.add("spring.datasource.username", POSTGRES::getUsername);
    properties.add("spring.datasource.password", POSTGRES::getPassword);
  }

  @Autowired WorkflowRepository repository;
  @Autowired SubmissionValidator validator;
  @Autowired TaskExecutor executor;
  @Autowired ChildTaskRunner children;
  @Autowired ObjectMapper mapper;
  @Autowired JdbcTemplate jdbc;
  @Autowired TestRestTemplate http;

  @BeforeEach
  void clear() {
    jdbc.execute("TRUNCATE workflows CASCADE");
  }

  @Test
  void transientFailureRetriesAfterRecordedDelayAndKeepsHistory() {
    UUID id = submit(task("flaky", "flaky", "{\"failUntilAttempt\":1}", 2, 10000));
    assertTrue(executor.executeNext("worker"));
    assertEquals("retry_wait", repository.get(id).tasks().getFirst().state());
    assertEquals("transient", repository.attempts(id).getFirst().errorCategory());
    jdbc.update(
        "UPDATE tasks SET next_eligible_at = clock_timestamp() + INTERVAL '1 minute' WHERE workflow_id = ?",
        id);
    assertTrue(repository.claim("early-worker").isEmpty());
    eligible(id);
    assertTrue(executor.executeNext("worker"));
    assertEquals("succeeded", repository.get(id).state());
    assertEquals(2, repository.get(id).tasks().getFirst().result().get("attempt").asInt());
    assertEquals(
        List.of("failed", "succeeded"),
        repository.attempts(id).stream().map(AttemptView::state).toList());
  }

  @Test
  void exhaustedRetriesSkipDependentsAndPermanentFailuresDoNotRetry() {
    UUID id =
        submit(
            task("a", "flaky", "{\"failUntilAttempt\":5}", 2, 10000),
            task("b", "sum", "{\"numbers\":[1]}", 1, 10000, "a"));
    assertTrue(executor.executeNext("worker"));
    eligible(id);
    assertTrue(executor.executeNext("worker"));
    assertEquals("failed", repository.get(id).state());
    assertEquals("skipped", repository.get(id).tasks().get(1).state());
    assertEquals(2, repository.attempts(id).size());
    UUID permanent = submit(task("permanent", "sum", "{\"numbers\":[1]}", 5, 10000));
    var claim = repository.claim("worker").orElseThrow();
    repository.fail(claim, "permanent", "Controlled permanent failure.");
    assertEquals("failed", repository.get(permanent).state());
    assertEquals(1, repository.attempts(permanent).size());
    assertTrue(repository.claim("worker").isEmpty());
  }

  @Test
  void expiredClaimsCannotRenewCompleteOrWriteEffectsAndRecoveryIsExclusive() throws Exception {
    UUID id = submit(task("write", "db_write", "{\"value\":7}", 2, 10000));
    var old = repository.claim("old-worker").orElseThrow();
    assertTrue(repository.heartbeat(old));
    expire(id);
    assertFalse(repository.heartbeat(old));
    assertThrows(
        LeaseLostException.class,
        () -> repository.succeed(old, mapper.createObjectNode().put("value", 7)));
    assertThrows(LeaseLostException.class, () -> repository.recordEffect(old, 7));
    var barrier = new CyclicBarrier(2);
    var pool = Executors.newFixedThreadPool(2);
    try {
      Callable<Integer> recover =
          () -> {
            barrier.await(10, TimeUnit.SECONDS);
            return repository.recoverExpired();
          };
      var results = pool.invokeAll(List.of(recover, recover));
      assertEquals(1, results.get(0).get() + results.get(1).get());
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
    assertEquals("lease_expired", repository.attempts(id).getFirst().errorCategory());
    eligible(id);
    var current = repository.claim("new-worker").orElseThrow();
    assertEquals(2, current.number());
    assertNotEquals(old.token(), current.token());
    assertFalse(repository.heartbeat(old));
    assertThrows(
        LeaseLostException.class,
        () -> repository.succeed(old, mapper.createObjectNode().put("value", 7)));
    repository.succeed(current, mapper.createObjectNode().put("value", 7));
    assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM task_effects", Integer.class));
    assertEquals("succeeded", repository.get(id).state());
  }

  @Test
  void effectAndCompletionRollBackTogetherAndRepeatedEffectsUseStableTaskIdentity() {
    UUID id = submit(task("write", "db_write", "{\"value\":7}", 2, 10000));
    var claim = repository.claim("worker").orElseThrow();
    jdbc.execute(
        "ALTER TABLE workflows ADD CONSTRAINT reject_success CHECK (state <> 'succeeded')");
    try {
      assertThrows(
          org.springframework.dao.DataAccessException.class,
          () -> repository.succeed(claim, mapper.createObjectNode().put("value", 7)));
      assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM task_effects", Integer.class));
      assertEquals("running", repository.attempts(id).getFirst().state());
    } finally {
      jdbc.execute("ALTER TABLE workflows DROP CONSTRAINT reject_success");
    }
    repository.recordEffect(claim, 7);
    repository.recordEffect(claim, 7);
    assertThrows(IllegalStateException.class, () -> repository.recordEffect(claim, 8));
    assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM task_effects", Integer.class));
    repository.succeed(claim, mapper.createObjectNode().put("value", 7));
    assertEquals("succeeded", repository.get(id).state());
  }

  @Test
  void hardTimeoutTerminatesAndReapsTheActualChild() throws Exception {
    UUID id = submit(task("delay", "delay", "{\"millis\":60000}", 1, 1000));
    var pool = Executors.newSingleThreadExecutor();
    try {
      var execution = pool.submit(() -> executor.executeNext("worker-timeout"));
      await(() -> !childHandles().isEmpty(), Duration.ofSeconds(5));
      var handles = childHandles();
      assertTrue(execution.get(10, TimeUnit.SECONDS));
      assertTrue(handles.stream().noneMatch(ProcessHandle::isAlive));
      assertEquals(0, children.activeChildren());
      assertEquals("failed", repository.get(id).state());
      assertEquals("timeout", repository.attempts(id).getFirst().errorCategory());
      assertNotNull(repository.attempts(id).getFirst().finishedAt());
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void cancellationStopsRunningChildrenPreservesCompletedTasksAndCancelsPendingTasks()
      throws Exception {
    UUID id =
        submit(
            task("a", "sum", "{\"numbers\":[1]}", 1, 10000),
            task("b", "delay", "{\"millis\":60000}", 3, 60000, "a"),
            task("c", "sum", "{\"numbers\":[1]}", 1, 10000, "b"));
    assertTrue(executor.executeNext("worker"));
    var pool = Executors.newSingleThreadExecutor();
    try {
      var execution = pool.submit(() -> executor.executeNext("worker-cancel"));
      await(() -> !childHandles().isEmpty(), Duration.ofSeconds(5));
      var handles = childHandles();
      var response = http.postForEntity("/workflows/" + id + "/cancel", null, WorkflowView.class);
      assertEquals(200, response.getStatusCode().value());
      assertEquals("cancelled", response.getBody().state());
      assertTrue(execution.get(10, TimeUnit.SECONDS));
      assertTrue(handles.stream().noneMatch(ProcessHandle::isAlive));
      assertEquals(
          List.of("succeeded", "cancelled", "cancelled"),
          repository.get(id).tasks().stream().map(TaskView::state).toList());
      assertEquals(
          List.of("succeeded", "cancelled"),
          repository.attempts(id).stream().map(AttemptView::state).toList());
      assertTrue(repository.claim("worker").isEmpty());
      assertEquals("cancelled", repository.cancel(id).state());
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void completionCancellationRaceHasOneConsistentTerminalOutcome() throws Exception {
    UUID id = submit(task("a", "sum", "{\"numbers\":[1]}", 1, 10000));
    var claim = repository.claim("worker").orElseThrow();
    var barrier = new CyclicBarrier(2);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var completed =
          pool.submit(
              () -> {
                barrier.await(10, TimeUnit.SECONDS);
                try {
                  repository.succeed(claim, mapper.createObjectNode().put("sum", 1));
                } catch (LeaseLostException expected) {
                  assertEquals("cancelled", repository.get(id).state());
                }
                return true;
              });
      var cancelled =
          pool.submit(
              () -> {
                barrier.await(10, TimeUnit.SECONDS);
                return repository.cancel(id);
              });
      assertTrue(completed.get(10, TimeUnit.SECONDS));
      cancelled.get(10, TimeUnit.SECONDS);
      String terminal = repository.get(id).state();
      assertTrue(List.of("succeeded", "cancelled").contains(terminal));
      assertEquals(terminal, repository.get(id).tasks().getFirst().state());
      assertEquals(terminal, repository.attempts(id).getFirst().state());
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void killedWorkerAfterDatabaseEffectRecoversWithoutDuplicatingEffect(@TempDir Path temporary)
      throws Exception {
    UUID id =
        submit(task("write", "db_write", "{\"value\":7,\"afterEffectMillis\":3000}", 2, 30000));
    Process worker = worker(temporary.resolve("killed-worker.log"));
    List<ProcessHandle> handles = List.of();
    try {
      await(
          () -> jdbc.queryForObject("SELECT count(*) FROM task_effects", Integer.class) == 1,
          Duration.ofSeconds(30));
      var metricPort =
          java.util.regex.Pattern.compile(
                  "Worker health and metrics server started on /127\\.0\\.0\\.1:(\\d+)")
              .matcher(readLog(temporary.resolve("killed-worker.log")));
      assertTrue(metricPort.find(), "Worker metrics port must be announced.");
      var metrics =
          java.net.http.HttpClient.newHttpClient()
              .send(
                  java.net.http.HttpRequest.newBuilder(
                          java.net.URI.create(
                              "http://127.0.0.1:" + metricPort.group(1) + "/metrics"))
                      .timeout(Duration.ofSeconds(5))
                      .GET()
                      .build(),
                  java.net.http.HttpResponse.BodyHandlers.ofString());
      assertEquals(200, metrics.statusCode());
      assertTrue(metrics.body().contains("workflow_effects 1.0"));
      handles = worker.descendants().toList();
      worker.destroyForcibly();
      assertTrue(worker.waitFor(10, TimeUnit.SECONDS));
      var stoppedChildren = handles;
      await(
          () -> stoppedChildren.stream().noneMatch(ProcessHandle::isAlive), Duration.ofSeconds(5));
      expire(id);
      assertEquals(1, repository.recoverExpired());
      eligible(id);
      assertTrue(executor.executeNext("replacement-worker"));
      assertEquals("succeeded", repository.get(id).state());
      assertEquals(2, repository.attempts(id).size());
      assertEquals("lease_expired", repository.attempts(id).getFirst().errorCategory());
      assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM task_effects", Integer.class));
      assertEquals(7L, jdbc.queryForObject("SELECT value FROM task_effects", Long.class));
    } finally {
      stopWorker(worker, handles);
    }
  }

  @Test
  void gracefulWorkerShutdownStopsChildAndRecordsRetryableOutcome(@TempDir Path temporary)
      throws Exception {
    UUID id = submit(task("delay", "delay", "{\"millis\":60000}", 2, 60000));
    Process worker = worker(temporary.resolve("shutdown-worker.log"));
    List<ProcessHandle> handles = List.of();
    try {
      await(() -> !worker.descendants().toList().isEmpty(), Duration.ofSeconds(30));
      handles = worker.descendants().toList();
      worker.destroy();
      assertTrue(worker.waitFor(15, TimeUnit.SECONDS));
      var stoppedChildren = handles;
      await(
          () -> stoppedChildren.stream().noneMatch(ProcessHandle::isAlive), Duration.ofSeconds(5));
      assertEquals(
          "retry_wait",
          repository.get(id).tasks().getFirst().state(),
          () -> readLog(temporary.resolve("shutdown-worker.log")));
      assertEquals("shutdown", repository.attempts(id).getFirst().errorCategory());
    } finally {
      stopWorker(worker, handles);
    }
  }

  @Test
  void attemptHistoryIsBoundedAndSupportsPagination() {
    var tasks = new TaskDefinition[100];
    for (int index = 0; index < tasks.length; index++) {
      tasks[index] = task("t" + index, "sum", "{\"numbers\":[1]}", 5, 10000);
    }
    UUID id = submit(tasks);
    for (int attempt = 1; attempt <= 500; attempt++) {
      eligible(id);
      var claim = repository.claim("worker").orElseThrow();
      assertTrue(claim.number() >= 1 && claim.number() <= 5);
      if (claim.number() == 5) {
        repository.succeed(claim, mapper.createObjectNode().put("sum", 1));
      } else {
        repository.fail(claim, "transient", "Controlled retry.");
      }
    }
    assertEquals("succeeded", repository.get(id).state());
    assertEquals(500, repository.attempts(id).size());
    var history =
        http.getForObject(
            "/workflows/" + id + "/attempts", com.fasterxml.jackson.databind.JsonNode.class);
    assertEquals(500, history.size());
    assertEquals(50, repository.attempts(id, 50, 450).size());
    assertTrue(repository.attempts(id, 50, 500).isEmpty());
    assertEquals(repository.attempts(id).subList(2, 4), repository.attempts(id, 2, 2));
    assertEquals(
        400,
        http.getForEntity("/workflows/" + id + "/attempts?limit=501", Object.class)
            .getStatusCode()
            .value());
    assertEquals(
        400,
        http.getForEntity("/workflows/" + id + "/attempts?offset=-1", Object.class)
            .getStatusCode()
            .value());
  }

  private TaskDefinition task(
      String id,
      String type,
      String parameters,
      int attempts,
      int timeout,
      String... dependencies) {
    try {
      return new TaskDefinition(
          id,
          type,
          mapper.readTree(parameters),
          List.of(dependencies),
          new TaskPolicy(attempts, timeout, 100));
    } catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
      throw new IllegalArgumentException("Invalid test fixture.", exception);
    }
  }

  private UUID submit(TaskDefinition... tasks) {
    String key = UUID.randomUUID().toString();
    return repository.submit(validator.validate(new Submission(List.of(tasks)), key), key).id();
  }

  private void eligible(UUID id) {
    jdbc.update(
        "UPDATE tasks SET next_eligible_at = clock_timestamp() - INTERVAL '1 second' WHERE workflow_id = ?",
        id);
  }

  private void expire(UUID id) {
    jdbc.update(
        "UPDATE attempts SET lease_expires_at = clock_timestamp() - INTERVAL '1 second' WHERE task_id IN (SELECT id FROM tasks WHERE workflow_id = ?) AND state = 'running'",
        id);
  }

  private List<ProcessHandle> childHandles() {
    return ProcessHandle.current()
        .descendants()
        .filter(
            handle ->
                Arrays.asList(handle.info().arguments().orElse(new String[0]))
                    .contains("--app.mode=child"))
        .toList();
  }

  private void await(BooleanSupplier condition, Duration timeout) throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertTrue(
        condition.getAsBoolean(), "Observed lifecycle condition did not occur before deadline.");
  }

  private Process worker(Path log) throws Exception {
    var command =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar",
                "target/reliable-workflow-execution-engine-0.1.0-SNAPSHOT.jar",
                "--app.mode=worker",
                "--worker.once=true",
                "--worker.metrics-port=0")
            .redirectErrorStream(true)
            .redirectOutput(log.toFile());
    command.environment().put("WORKFLOW_DB_URL", POSTGRES.getJdbcUrl());
    command.environment().put("WORKFLOW_DB_USER", POSTGRES.getUsername());
    command.environment().put("WORKFLOW_DB_PASSWORD", POSTGRES.getPassword());
    return command.start();
  }

  private void stopWorker(Process worker, List<ProcessHandle> handles) throws InterruptedException {
    ChildTaskRunner.terminate(worker);
    for (ProcessHandle handle : handles) {
      if (handle.isAlive()) {
        handle.destroyForcibly();
      }
    }
    assertTrue(worker.waitFor(5, TimeUnit.SECONDS));
  }

  private String readLog(Path path) {
    try {
      return Files.readString(path);
    } catch (java.io.IOException exception) {
      throw new java.io.UncheckedIOException(exception);
    }
  }
}
