package com.example.workflow;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WorkflowIT {
  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine");

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry properties) {
    properties.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    properties.add("spring.datasource.username", POSTGRES::getUsername);
    properties.add("spring.datasource.password", POSTGRES::getPassword);
  }

  @Autowired TestRestTemplate http;
  @Autowired WorkflowRepository repository;
  @Autowired SubmissionValidator validator;
  @Autowired TaskExecutor executor;
  @Autowired JdbcTemplate jdbc;
  @Autowired ObjectMapper mapper;

  @BeforeEach
  void clearDatabase() {
    jdbc.execute("TRUNCATE workflows CASCADE");
  }

  @Test
  @Order(1)
  void apiSubmissionExecutesAndExposesDurableResultAndAttempt() throws Exception {
    var response = post(validJson(), "first");
    assertEquals(201, response.getStatusCode().value());
    UUID id = UUID.fromString(response.getBody().get("id").asText());
    assertEquals("/workflows/" + id, response.getHeaders().getLocation().getPath());
    assertEquals("ready", repository.get(id).state());
    assertTrue(repository.attempts(id).isEmpty());

    assertTrue(executor.executeNext("worker-1"));
    assertFalse(executor.executeNext("worker-1"));
    var workflow = http.getForObject("/workflows/" + id, JsonNode.class);
    assertEquals("succeeded", workflow.get("state").asText());
    assertEquals(6, workflow.get("tasks").get(0).get("result").get("sum").asLong());
    var history = http.getForObject("/workflows/" + id + "/attempts", JsonNode.class);
    assertEquals(1, history.size());
    assertEquals("succeeded", history.get(0).get("state").asText());
    assertEquals("worker-1", history.get(0).get("owner").asText());
    assertNotNull(history.get(0).get("finishedAt"));
    assertEquals(200, http.getForEntity("/health/ready", JsonNode.class).getStatusCode().value());
    assertEquals(
        200, http.getForEntity("/actuator/prometheus", String.class).getStatusCode().value());
  }

  @Test
  @Order(2)
  void concurrentDuplicateSubmissionsCreateOneWorkflowAndDifferentRequestConflicts()
      throws Exception {
    var input = validated();
    var results = race(6, () -> repository.submit(input, "shared-key"));
    assertEquals(1, results.stream().filter(WorkflowModels.SubmissionResult::created).count());
    assertEquals(1, results.stream().map(WorkflowModels.SubmissionResult::id).distinct().count());
    assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM tasks", Integer.class));
    assertEquals(200, post(validJson(), "shared-key").getStatusCode().value());
    assertEquals(
        409, post(validJson().replace("[1,2,3]", "[9]"), "shared-key").getStatusCode().value());
  }

  @Test
  @Order(3)
  void competingWorkersClaimOneTaskAndInvalidOwnershipCannotCompleteIt() throws Exception {
    UUID id = repository.submit(validated(), "claim-key").id();
    var claims = race(6, () -> repository.claim(UUID.randomUUID().toString()));
    assertEquals(1, claims.stream().filter(java.util.Optional::isPresent).count());
    var claim = claims.stream().flatMap(java.util.Optional::stream).findFirst().orElseThrow();
    var forged =
        new WorkflowModels.Claim(
            claim.taskId(),
            claim.workflowId(),
            claim.attemptId(),
            UUID.randomUUID(),
            claim.owner(),
            claim.task());
    var result = mapper.createObjectNode().put("sum", 6);
    assertThrows(IllegalStateException.class, () -> repository.succeed(forged, result));
    assertEquals("running", repository.get(id).state());
    assertEquals("running", repository.attempts(id).getFirst().state());
    repository.succeed(claim, result);
    assertThrows(IllegalStateException.class, () -> repository.succeed(claim, result));
    assertEquals("succeeded", repository.get(id).state());
    assertEquals(1, repository.attempts(id).size());
  }

  @Test
  @Order(4)
  void failedFinalUpdateRollsBackTaskAndAttemptCompletion() throws Exception {
    UUID id = repository.submit(validated(), "atomic-key").id();
    var claim = repository.claim("worker").orElseThrow();
    jdbc.execute(
        "ALTER TABLE workflows ADD CONSTRAINT reject_success CHECK (state <> 'succeeded')");
    try {
      assertThrows(
          org.springframework.dao.DataAccessException.class,
          () -> repository.succeed(claim, mapper.createObjectNode().put("sum", 6)));
      assertEquals("running", repository.get(id).state());
      assertEquals("running", repository.get(id).tasks().getFirst().state());
      assertEquals("running", repository.attempts(id).getFirst().state());
      assertNull(repository.get(id).tasks().getFirst().result());
    } finally {
      jdbc.execute("ALTER TABLE workflows DROP CONSTRAINT reject_success");
    }
    repository.succeed(claim, mapper.createObjectNode().put("sum", 6));
  }

  @Test
  @Order(5)
  void invalidApiRequestsDoNotPersistAnything() {
    assertEquals(400, post("{\"tasks\":[]}", "invalid").getStatusCode().value());
    assertEquals(
        400,
        post(validJson().replace("\"type\":\"sum\"", "\"type\":\"java\""), "invalid")
            .getStatusCode()
            .value());
    assertEquals(
        400,
        post(validJson().replace("\"id\":\"t1\"", "\"id\":\"t1\",\"unknown\":true"), "invalid")
            .getStatusCode()
            .value());
    var missingKey = new HttpHeaders();
    missingKey.setContentType(MediaType.APPLICATION_JSON);
    assertEquals(
        400,
        http.exchange(
                "/workflows",
                HttpMethod.POST,
                new HttpEntity<>(validJson(), missingKey),
                JsonNode.class)
            .getStatusCode()
            .value());
    assertEquals(
        400, http.getForEntity("/workflows/not-a-uuid", JsonNode.class).getStatusCode().value());
    assertEquals(
        404,
        http.getForEntity("/workflows/" + UUID.randomUUID(), JsonNode.class)
            .getStatusCode()
            .value());
    assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM workflows", Integer.class));
  }

  @Test
  @Order(6)
  void freshWorkerJvmExecutesPreviouslyPersistedWorkflow(@TempDir Path temporary) throws Exception {
    UUID id = repository.submit(validated(), "fresh-worker").id();
    Path log = temporary.resolve("worker.log");
    Path java = Path.of(System.getProperty("java.home"), "bin", "java");
    Process worker =
        new ProcessBuilder(
                java.toString(),
                "-jar",
                "target/reliable-workflow-execution-engine-0.1.0-SNAPSHOT.jar",
                "--app.mode=worker",
                "--worker.once=true",
                "--worker.metrics-port=0",
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=" + POSTGRES.getUsername(),
                "--spring.datasource.password=" + POSTGRES.getPassword())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    try {
      assertTrue(worker.waitFor(90, TimeUnit.SECONDS), "Worker did not exit within 90 seconds");
      assertEquals(0, worker.exitValue(), () -> readLog(log));
      assertEquals("succeeded", repository.get(id).state());
      assertEquals(6, repository.get(id).tasks().getFirst().result().get("sum").asLong());
    } finally {
      if (worker.isAlive()) {
        worker.destroyForcibly();
        assertTrue(worker.waitFor(10, TimeUnit.SECONDS), "Worker could not be reaped");
      }
    }
  }

  @Test
  @Order(7)
  void fanInWaitsForAllPrerequisitesAndConcurrentCompletionsReleaseItOnce() throws Exception {
    UUID id = submitGraph("fan-in", task("a"), task("b"), task("join", "a", "b"));
    assertEquals("ready", taskView(id, "a").state());
    assertEquals("pending", taskView(id, "join").state());
    assertEquals(List.of("a", "b"), taskView(id, "join").dependencies());
    var a = repository.claim("worker-a").orElseThrow();
    var b = repository.claim("worker-b").orElseThrow();
    assertEquals("a", a.task().id());
    assertEquals("b", b.task().id());
    assertTrue(repository.claim("worker-c").isEmpty());

    var claims = List.of(a, b);
    var next = new java.util.concurrent.atomic.AtomicInteger();
    race(
        2,
        () -> {
          var claim = claims.get(next.getAndIncrement());
          repository.succeed(claim, mapper.createObjectNode().put("sum", 1));
          return true;
        });
    assertEquals("running", repository.get(id).state());
    assertEquals("ready", taskView(id, "join").state());
    var contenders = race(6, () -> repository.claim(UUID.randomUUID().toString()));
    assertEquals(1, contenders.stream().filter(java.util.Optional::isPresent).count());
    var join = contenders.stream().flatMap(java.util.Optional::stream).findFirst().orElseThrow();
    assertEquals("join", join.task().id());
    repository.succeed(join, mapper.createObjectNode().put("sum", 1));
    assertEquals("succeeded", repository.get(id).state());
    assertEquals(3, repository.attempts(id).size());
    assertTrue(
        repository.attempts(id).stream().allMatch(attempt -> "succeeded".equals(attempt.state())));
  }

  @Test
  @Order(8)
  void failedBranchSkipsDescendantsButIndependentBranchContinues() throws Exception {
    UUID id =
        submitGraph(
            "failed-branch",
            task("bad"),
            task("good"),
            task("join", "bad", "good"),
            task("downstream", "join"),
            task("independent", "good"));
    var bad = repository.claim("worker-bad").orElseThrow();
    var good = repository.claim("worker-good").orElseThrow();
    assertEquals("bad", bad.task().id());
    assertEquals("good", good.task().id());
    repository.fail(bad, "permanent", "Controlled task failure");
    assertEquals("skipped", taskView(id, "join").state());
    assertEquals("skipped", taskView(id, "downstream").state());
    assertEquals("pending", taskView(id, "independent").state());
    assertEquals("running", repository.get(id).state());
    assertTrue(repository.claim("worker-idle").isEmpty());
    repository.succeed(good, mapper.createObjectNode().put("sum", 1));
    assertEquals("ready", taskView(id, "independent").state());
    assertTrue(executor.executeNext("worker-independent"));
    assertEquals("succeeded", taskView(id, "independent").state());
    assertEquals("failed", repository.get(id).state());
    assertEquals(3, repository.attempts(id).size());
    assertTrue(
        repository.attempts(id).stream()
            .noneMatch(attempt -> List.of("join", "downstream").contains(attempt.taskId())));
  }

  @Test
  @Order(9)
  void schedulingFailureRollsBackCompletionAndDependentReadiness() throws Exception {
    UUID id = submitGraph("schedule-rollback", task("a"), task("join", "a"));
    var root = repository.claim("worker").orElseThrow();
    jdbc.execute(
        """
        ALTER TABLE tasks ADD CONSTRAINT reject_join_ready
        CHECK (task_key <> 'join' OR state <> 'ready')
        """);
    try {
      assertThrows(
          org.springframework.dao.DataAccessException.class,
          () -> repository.succeed(root, mapper.createObjectNode().put("sum", 1)));
      assertEquals("running", taskView(id, "a").state());
      assertNull(taskView(id, "a").result());
      assertEquals("pending", taskView(id, "join").state());
      assertEquals("running", repository.attempts(id).getFirst().state());
    } finally {
      jdbc.execute("ALTER TABLE tasks DROP CONSTRAINT reject_join_ready");
    }
    repository.succeed(root, mapper.createObjectNode().put("sum", 1));
    assertEquals("ready", taskView(id, "join").state());
    assertTrue(executor.executeNext("worker"));
    assertEquals("succeeded", repository.get(id).state());
  }

  @Test
  @Order(10)
  void reorderedGraphSubmissionIsIdempotentAndInvalidGraphsNeverPersist() throws Exception {
    var tasks = List.of(task("a"), task("b"), task("join", "a", "b"));
    var first = post(mapper.writeValueAsString(new WorkflowModels.Submission(tasks)), "dag-key");
    assertEquals(201, first.getStatusCode().value());
    var reordered =
        post(
            mapper.writeValueAsString(
                new WorkflowModels.Submission(
                    List.of(task("join", "b", "a"), task("b"), task("a")))),
            "dag-key");
    assertEquals(200, reordered.getStatusCode().value());
    assertEquals(first.getBody().get("id"), reordered.getBody().get("id"));
    assertEquals(
        409,
        post(
                mapper.writeValueAsString(
                    new WorkflowModels.Submission(
                        List.of(task("a"), task("b"), task("join", "a")))),
                "dag-key")
            .getStatusCode()
            .value());
    for (var invalid :
        List.of(
            List.of(task("a"), task("a")),
            List.of(task("a", "missing")),
            List.of(task("a", "b"), task("b", "a")))) {
      assertEquals(
          400,
          post(mapper.writeValueAsString(new WorkflowModels.Submission(invalid)), "invalid-dag")
              .getStatusCode()
              .value());
    }
    assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM workflows", Integer.class));
    assertEquals(3, jdbc.queryForObject("SELECT count(*) FROM tasks", Integer.class));
    assertEquals(2, jdbc.queryForObject("SELECT count(*) FROM task_dependencies", Integer.class));
  }

  @Test
  @Order(11)
  void concurrentWorkersExecuteIndependentTasksWithoutDuplicateAttempts() throws Exception {
    UUID id =
        submitGraph(
            "parallel",
            task("a"),
            task("b"),
            task("c"),
            task("d"),
            task("join", "a", "b", "c", "d"));
    for (int round = 0; round < 10 && !"succeeded".equals(repository.get(id).state()); round++) {
      race(6, () -> executor.executeNext(UUID.randomUUID().toString()));
    }
    assertEquals("succeeded", repository.get(id).state());
    assertEquals(5, repository.attempts(id).size());
    assertEquals(
        5,
        repository.attempts(id).stream()
            .map(WorkflowModels.AttemptView::taskId)
            .distinct()
            .count());
    assertTrue(
        repository.get(id).tasks().stream().allMatch(task -> "succeeded".equals(task.state())));
  }

  @Test
  @Order(12)
  void upgradePreservesExistingSingleTaskWorkflowAndItsIdempotencyHash() throws Exception {
    var dataSource =
        new DriverManagerDataSource(
            POSTGRES.getJdbcUrl() + "&currentSchema=upgrade_check",
            POSTGRES.getUsername(),
            POSTGRES.getPassword());
    var flyway =
        Flyway.configure()
            .dataSource(dataSource)
            .schemas("upgrade_check")
            .defaultSchema("upgrade_check")
            .target("1")
            .load();
    flyway.migrate();
    var upgradedJdbc = new JdbcTemplate(dataSource);
    UUID workflowId = UUID.randomUUID();
    UUID taskId = UUID.randomUUID();
    var parameters = mapper.createObjectNode();
    parameters.putArray("numbers").add(1).add(2).add(3);
    var oldNormalized =
        new WorkflowModels.Submission(
            List.of(new WorkflowModels.TaskDefinition("t1", "sum", parameters, List.of())));
    String oldHash =
        java.util.HexFormat.of()
            .formatHex(
                java.security.MessageDigest.getInstance("SHA-256")
                    .digest(mapper.writeValueAsBytes(oldNormalized)));
    upgradedJdbc.update(
        "INSERT INTO workflows (id, idempotency_key, request_hash, state) VALUES (?, 'legacy', ?, 'ready')",
        workflowId,
        oldHash);
    upgradedJdbc.update(
        """
        INSERT INTO tasks (id, workflow_id, task_key, type, parameters, state)
        VALUES (?, ?, 't1', 'sum', ?::jsonb, 'ready')
        """,
        taskId,
        workflowId,
        parameters.toString());
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("upgrade_check")
        .defaultSchema("upgrade_check")
        .load()
        .migrate();
    var upgradedRepository =
        new WorkflowRepository(
            upgradedJdbc,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            mapper);
    assertEquals(
        new WorkflowModels.SubmissionResult(workflowId, false),
        upgradedRepository.submit(validated(), "legacy"));
    var claim = upgradedRepository.claim("upgraded-worker").orElseThrow();
    upgradedRepository.succeed(claim, mapper.createObjectNode().put("sum", 6));
    assertEquals("succeeded", upgradedRepository.get(workflowId).state());
    UUID dag =
        upgradedRepository
            .submit(
                validator.validate(
                    new WorkflowModels.Submission(List.of(task("a"), task("b", "a"))), "new-dag"),
                "new-dag")
            .id();
    assertEquals(2, upgradedRepository.get(dag).tasks().size());
    var root = upgradedRepository.claim("upgraded-worker").orElseThrow();
    upgradedRepository.succeed(root, mapper.createObjectNode().put("sum", 1));
    var child = upgradedRepository.claim("upgraded-worker").orElseThrow();
    upgradedRepository.succeed(child, mapper.createObjectNode().put("sum", 1));
    assertEquals("succeeded", upgradedRepository.get(dag).state());
  }

  @Test
  @Order(13)
  void partialFanInAndLinearChainOnlyReleaseSuccessfulPrerequisites() throws Exception {
    UUID id =
        submitGraph("partial", task("a"), task("b"), task("join", "a", "b"), task("tail", "join"));
    var a = repository.claim("worker-a").orElseThrow();
    var b = repository.claim("worker-b").orElseThrow();
    repository.succeed(a, mapper.createObjectNode().put("sum", 1));
    assertEquals("pending", taskView(id, "join").state());
    assertEquals("pending", taskView(id, "tail").state());
    assertTrue(repository.claim("worker-waiting").isEmpty());
    repository.succeed(b, mapper.createObjectNode().put("sum", 1));
    assertEquals("ready", taskView(id, "join").state());
    assertEquals("pending", taskView(id, "tail").state());
    assertTrue(executor.executeNext("worker"));
    assertEquals("ready", taskView(id, "tail").state());
    assertEquals("running", repository.get(id).state());
    assertTrue(executor.executeNext("worker"));
    assertEquals("succeeded", repository.get(id).state());
    assertEquals(4, repository.attempts(id).size());
  }

  @Test
  @Order(14)
  void dependencyWritesAreAtomicAndCannotCrossWorkflowBoundaries() {
    jdbc.execute("ALTER TABLE task_dependencies ADD CONSTRAINT reject_edges CHECK (false)");
    try {
      assertThrows(
          org.springframework.dao.DataAccessException.class,
          () -> submitGraph("rejected", task("a"), task("b", "a")));
      assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM workflows", Integer.class));
      assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM tasks", Integer.class));
      assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM task_dependencies", Integer.class));
    } finally {
      jdbc.execute("ALTER TABLE task_dependencies DROP CONSTRAINT reject_edges");
    }
    UUID first = submitGraph("first", task("a"), task("b", "a"));
    UUID second = submitGraph("second", task("other"));
    assertThrows(
        org.springframework.dao.DataAccessException.class,
        () ->
            jdbc.update(
                """
            INSERT INTO task_dependencies (workflow_id, task_id, depends_on_id)
            SELECT ?, a.id, b.id FROM tasks a CROSS JOIN tasks b
            WHERE a.workflow_id = ? AND a.task_key = 'a' AND b.workflow_id = ?
            """,
                first,
                first,
                second));
    assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM task_dependencies", Integer.class));
  }

  @Test
  @Order(15)
  void transactionRollbackFailureReturnsStructuredUnavailableResponse() throws Exception {
    var unavailable = mock(WorkflowRepository.class);
    when(unavailable.submit(any(), anyString()))
        .thenThrow(
            new TransactionSystemException(
                "JDBC rollback failed", new SQLException("Connection is closed")));
    var api =
        MockMvcBuilders.standaloneSetup(new WorkflowController(unavailable, validator, jdbc))
            .setControllerAdvice(new ApiExceptionHandler())
            .build();
    api.perform(
            MockMvcRequestBuilders.post("/workflows")
                .contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", "rollback-error")
                .content(validJson()))
        .andExpect(status().isServiceUnavailable())
        .andExpect(jsonPath("$.code").value("persistence_unavailable"));
  }

  @Test
  @Order(16)
  void maximumSizeWorkflowReturnsEveryTaskAndAttempt() throws Exception {
    var tasks = new ArrayList<WorkflowModels.TaskDefinition>();
    for (int index = 0; index < 100; index++) {
      String taskId = "t" + index;
      tasks.add(index == 0 ? task(taskId) : task(taskId, "t" + (index - 1)));
    }
    var submitted =
        post(mapper.writeValueAsString(new WorkflowModels.Submission(tasks)), "maximum-size");
    assertEquals(201, submitted.getStatusCode().value());
    UUID id = UUID.fromString(submitted.getBody().get("id").asText());
    for (int index = 0; index < 100; index++) {
      assertTrue(executor.executeNext("worker"), "Task " + index + " should be eligible");
    }
    assertFalse(executor.executeNext("worker"));
    var workflow = http.getForObject("/workflows/" + id, JsonNode.class);
    assertEquals("succeeded", workflow.get("state").asText());
    assertEquals(100, workflow.get("tasks").size());
    for (var task : workflow.get("tasks")) {
      assertEquals("succeeded", task.get("state").asText());
      assertEquals(1, task.get("result").get("sum").asLong());
      assertTrue(task.get("dependencies").isArray());
    }
    var history = http.getForObject("/workflows/" + id + "/attempts", JsonNode.class);
    assertEquals(100, history.size());
    var attemptedTasks = new java.util.HashSet<String>();
    for (var attempt : history) {
      attemptedTasks.add(attempt.get("taskId").asText());
    }
    assertEquals(100, attemptedTasks.size());
  }

  @Test
  @Order(17)
  void stoppedDatabaseProducesUnavailableResponsesButProcessRemainsLive() {
    POSTGRES.stop();
    var ready = http.getForEntity("/health/ready", JsonNode.class);
    assertEquals(503, ready.getStatusCode().value());
    assertEquals("persistence_unavailable", ready.getBody().get("code").asText());
    var submission = post(validJson(), "database-down");
    assertEquals(503, submission.getStatusCode().value());
    assertEquals("persistence_unavailable", submission.getBody().get("code").asText());
    assertEquals(200, http.getForEntity("/health/live", JsonNode.class).getStatusCode().value());
  }

  private WorkflowModels.TaskDefinition task(String id, String... dependencies) {
    var parameters = mapper.createObjectNode();
    parameters.putArray("numbers").add(1);
    return new WorkflowModels.TaskDefinition(id, "sum", parameters, List.of(dependencies));
  }

  private UUID submitGraph(String key, WorkflowModels.TaskDefinition... tasks) {
    return repository
        .submit(validator.validate(new WorkflowModels.Submission(List.of(tasks)), key), key)
        .id();
  }

  private WorkflowModels.TaskView taskView(UUID workflowId, String taskId) {
    return repository.get(workflowId).tasks().stream()
        .filter(task -> task.id().equals(taskId))
        .findFirst()
        .orElseThrow();
  }

  private org.springframework.http.ResponseEntity<JsonNode> post(String json, String key) {
    var headers = new HttpHeaders();
    headers.setContentType(MediaType.APPLICATION_JSON);
    headers.set("Idempotency-Key", key);
    return http.exchange(
        "/workflows", HttpMethod.POST, new HttpEntity<>(json, headers), JsonNode.class);
  }

  private WorkflowModels.ValidatedSubmission validated() throws Exception {
    return validator.validate(
        mapper.readValue(validJson(), WorkflowModels.Submission.class), "key");
  }

  private String validJson() {
    return "{\"tasks\":[{\"id\":\"t1\",\"type\":\"sum\",\"parameters\":{\"numbers\":[1,2,3]}}]}";
  }

  private <T> List<T> race(int count, Callable<T> operation) throws Exception {
    var barrier = new CyclicBarrier(count);
    var pool = Executors.newFixedThreadPool(count);
    try {
      var jobs = new ArrayList<Callable<T>>();
      for (int index = 0; index < count; index++) {
        jobs.add(
            () -> {
              barrier.await(10, TimeUnit.SECONDS);
              return operation.call();
            });
      }
      var results = new ArrayList<T>();
      for (var future : pool.invokeAll(jobs, 20, TimeUnit.SECONDS)) {
        results.add(future.get(5, TimeUnit.SECONDS));
      }
      return results;
    } finally {
      pool.shutdownNow();
      assertTrue(
          pool.awaitTermination(10, TimeUnit.SECONDS), "Concurrent test threads did not exit");
    }
  }

  private String readLog(Path log) {
    try {
      return Files.readString(log);
    } catch (java.io.IOException exception) {
      throw new java.io.UncheckedIOException(exception);
    }
  }
}
