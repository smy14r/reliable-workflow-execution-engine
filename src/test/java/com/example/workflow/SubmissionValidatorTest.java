package com.example.workflow;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.web.server.ResponseStatusException;

class SubmissionValidatorTest {
  private final ObjectMapper mapper = new ObjectMapper();
  private final SubmissionValidator validator = new SubmissionValidator(mapper);

  @Test
  void equivalentRequestsHaveTheSameHash() throws Exception {
    var omitted =
        submission(
            """
        {"tasks":[{"id":"t1","type":"sum","parameters":{"numbers":[1,2,-3]}}]}
        """);
    var explicit =
        submission(
            """
        {"tasks":[{"parameters":{"numbers":[1,2,-3]},"dependencies":[],"type":"sum","id":"t1"}]}
        """);
    assertEquals(
        validator.validate(omitted, "key").requestHash(),
        validator.validate(explicit, "key").requestHash());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{}",
        "{\"tasks\":[]}",
        "{\"tasks\":[null]}",
        "{\"tasks\":[{},{}]}",
        "{\"tasks\":[{\"id\":\"\",\"type\":\"sum\"}]}",
        "{\"tasks\":[{\"id\":\"bad id\",\"type\":\"sum\"}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"java\"}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"dependencies\":[\"t\"]}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":null}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[1.5]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[\"1\"]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[null]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[1000001]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[-1000001]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[99999999999999999999]}}]}",
        "{\"tasks\":[{\"id\":\"t\",\"type\":\"sum\",\"parameters\":{\"numbers\":[1],\"command\":\"anything\"}}]}"
      })
  void rejectsInvalidWorkflows(String json) throws Exception {
    var input = submission(json);
    var exception =
        assertThrows(ResponseStatusException.class, () -> validator.validate(input, "key"));
    assertEquals(400, exception.getStatusCode().value());
  }

  @Test
  void enforcesTaskAndParameterLimitsAtTheBoundary() {
    var parameters = mapper.createObjectNode();
    var numbers = parameters.putArray("numbers");
    for (int index = 0; index < 1000; index++) {
      numbers.add(index % 2 == 0 ? 1_000_000 : -1_000_000);
    }
    var task = new WorkflowModels.TaskDefinition("a".repeat(64), "sum", parameters, null);
    var input = new WorkflowModels.Submission(java.util.List.of(task));
    var validated = validator.validate(input, "key");
    assertEquals(
        0, new TaskHandlers(mapper).execute(validated.tasks().getFirst()).get("sum").asLong());
    numbers.add(1);
    assertThrows(ResponseStatusException.class, () -> validator.validate(input, "key"));
    var validParameters = mapper.createObjectNode();
    validParameters.putArray("numbers").add(1);
    var oversizedId =
        new WorkflowModels.TaskDefinition("a".repeat(65), "sum", validParameters, null);
    assertThrows(
        ResponseStatusException.class,
        () ->
            validator.validate(
                new WorkflowModels.Submission(java.util.List.of(oversizedId)), "key"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "with spaces", "\u00e9", "a\nb"})
  void rejectsInvalidIdempotencyKeys(String key) throws Exception {
    var input = validSubmission();
    assertThrows(ResponseStatusException.class, () -> validator.validate(input, key));
  }

  @Test
  void rejectsMissingOrOversizedIdempotencyKeys() throws Exception {
    var input = validSubmission();
    assertThrows(ResponseStatusException.class, () -> validator.validate(input, null));
    assertThrows(ResponseStatusException.class, () -> validator.validate(input, "a".repeat(129)));
    assertNotNull(validator.validate(input, "a".repeat(128)));
  }

  @Test
  void normalizesTaskAndDependencyOrderButPreservesGraphAndParameters() {
    var a = task("a", List.of());
    var b = task("b", List.of());
    var c = task("c", List.of("a", "b"));
    var original = validator.validate(new WorkflowModels.Submission(List.of(a, b, c)), "key");
    var reordered =
        validator.validate(
            new WorkflowModels.Submission(List.of(task("c", List.of("b", "a")), b, a)), "key");
    assertEquals(original.requestHash(), reordered.requestHash());
    assertNotEquals(
        original.requestHash(),
        validator
            .validate(new WorkflowModels.Submission(List.of(a, b, task("c", List.of("a")))), "key")
            .requestHash());
  }

  @Test
  void explicitDefaultPolicyPreservesSubmissionIdentity() {
    var input = task("a", List.of());
    var explicit =
        new WorkflowModels.TaskDefinition(
            input.id(),
            input.type(),
            input.parameters(),
            input.dependencies(),
            WorkflowModels.TaskPolicy.DEFAULT);
    assertEquals(
        validator.validate(new WorkflowModels.Submission(List.of(input)), "key").requestHash(),
        validator.validate(new WorkflowModels.Submission(List.of(explicit)), "key").requestHash());
  }

  @Test
  void policyAndNewHandlersAreBoundedAndAffectIdempotency() throws Exception {
    var valid =
        submission(
            """
        {"tasks":[{"id":"write","type":"db_write","parameters":{"value":7},
          "policy":{"maxAttempts":5,"timeoutMillis":60000,"retryDelayMillis":5000}}]}
        """);
    assertEquals(
        5, validator.validate(valid, "key").tasks().getFirst().effectivePolicy().maxAttempts());
    for (String policy :
        List.of(
            "{\"maxAttempts\":0,\"timeoutMillis\":1000,\"retryDelayMillis\":100}",
            "{\"maxAttempts\":6,\"timeoutMillis\":1000,\"retryDelayMillis\":100}",
            "{\"maxAttempts\":2,\"timeoutMillis\":99,\"retryDelayMillis\":100}",
            "{\"maxAttempts\":2,\"timeoutMillis\":60001,\"retryDelayMillis\":100}",
            "{\"maxAttempts\":2,\"timeoutMillis\":1000,\"retryDelayMillis\":49}",
            "{\"maxAttempts\":2,\"timeoutMillis\":1000,\"retryDelayMillis\":5001}")) {
      var request =
          submission(
              "{\"tasks\":[{\"id\":\"a\",\"type\":\"delay\",\"parameters\":{\"millis\":1},\"policy\":"
                  + policy
                  + "}]}");
      assertThrows(ResponseStatusException.class, () -> validator.validate(request, "key"));
    }
    for (String task :
        List.of(
            "{\"id\":\"a\",\"type\":\"delay\",\"parameters\":{\"millis\":60001}}",
            "{\"id\":\"a\",\"type\":\"flaky\",\"parameters\":{\"failUntilAttempt\":6}}",
            "{\"id\":\"a\",\"type\":\"db_write\",\"parameters\":{\"value\":1000001}}",
            "{\"id\":\"a\",\"type\":\"db_write\",\"parameters\":{\"value\":1,\"afterEffectMillis\":60001}}",
            "{\"id\":\"a\",\"type\":\"db_write\",\"parameters\":{\"value\":1,\"command\":\"anything\"}}")) {
      var request = submission("{\"tasks\":[" + task + "]}");
      assertThrows(ResponseStatusException.class, () -> validator.validate(request, "key"));
    }
  }

  @Test
  void rejectsDuplicateIdsUnknownReferencesAndDuplicateDependencies() {
    assertInvalidGraph(List.of(task("a", List.of()), task("a", List.of())));
    assertInvalidGraph(List.of(task("a", List.of("missing"))));
    assertInvalidGraph(List.of(task("a", List.of()), task("b", List.of("a", "a"))));
    assertInvalidGraph(List.of(task("a", java.util.Arrays.asList((String) null))));
    assertInvalidGraph(List.of(task("a", List.of("bad id"))));
  }

  @Test
  void rejectsCyclesEvenWhenAnIndependentRootIsValid() {
    assertInvalidGraph(List.of(task("a", List.of("b")), task("b", List.of("a"))));
    assertInvalidGraph(
        List.of(
            task("root", List.of()),
            task("a", List.of("b")),
            task("b", List.of("c")),
            task("c", List.of("a"))));
  }

  @Test
  void enforcesExactTaskAndEdgeCountLimits() {
    var maximumChain = new ArrayList<WorkflowModels.TaskDefinition>();
    for (int index = 0; index < 100; index++) {
      maximumChain.add(task("t" + index, index == 0 ? List.of() : List.of("t" + (index - 1))));
    }
    assertEquals(
        100, validator.validate(new WorkflowModels.Submission(maximumChain), "key").tasks().size());
    maximumChain.add(task("overflow", List.of()));
    assertInvalidGraph(maximumChain);

    var graph = new ArrayList<WorkflowModels.TaskDefinition>();
    var roots = new ArrayList<String>();
    for (int index = 0; index < 20; index++) {
      String id = "root" + index;
      roots.add(id);
      graph.add(task(id, List.of()));
    }
    for (int index = 0; index < 50; index++) {
      graph.add(task("leaf" + index, roots));
    }
    assertEquals(
        70, validator.validate(new WorkflowModels.Submission(graph), "key").tasks().size());
    graph.add(task("extra", List.of("root0")));
    assertInvalidGraph(graph);
  }

  private WorkflowModels.TaskDefinition task(String id, List<String> dependencies) {
    var parameters = mapper.createObjectNode();
    parameters.putArray("numbers").add(1);
    return new WorkflowModels.TaskDefinition(id, "sum", parameters, dependencies);
  }

  private void assertInvalidGraph(List<WorkflowModels.TaskDefinition> tasks) {
    var error =
        assertThrows(
            ResponseStatusException.class,
            () -> validator.validate(new WorkflowModels.Submission(tasks), "key"));
    assertEquals(400, error.getStatusCode().value());
  }

  private WorkflowModels.Submission validSubmission() throws Exception {
    return submission(
        """
        {"tasks":[{"id":"t","type":"sum","parameters":{"numbers":[1]}}]}
        """);
  }

  private WorkflowModels.Submission submission(String json) throws Exception {
    return mapper.readValue(json, WorkflowModels.Submission.class);
  }
}
