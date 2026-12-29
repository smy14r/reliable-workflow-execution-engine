package com.example.workflow;

import static com.example.workflow.WorkflowModels.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
public class SubmissionValidator {
  private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9._:-]{1,64}");
  private static final Pattern IDEMPOTENCY_KEY = Pattern.compile("[A-Za-z0-9._:-]{1,128}");
  private final ObjectMapper mapper;

  public SubmissionValidator(ObjectMapper mapper) {
    this.mapper = mapper;
  }

  public ValidatedSubmission validate(Submission submission, String idempotencyKey) {
    if (idempotencyKey == null || !IDEMPOTENCY_KEY.matcher(idempotencyKey).matches()) {
      throw invalid(
          "Idempotency-Key must contain 1-128 ASCII letters, digits, '.', '_', ':' or '-'.");
    }
    if (submission == null
        || submission.tasks() == null
        || submission.tasks().isEmpty()
        || submission.tasks().size() > 100) {
      throw invalid("A workflow must contain 1-100 tasks.");
    }
    var tasks = new ArrayList<TaskDefinition>();
    var identifiers = new HashSet<String>();
    int edgeCount = 0;
    for (TaskDefinition task : submission.tasks()) {
      TaskDefinition validated = validateTask(task);
      if (!identifiers.add(validated.id())) {
        throw invalid("Duplicate task id: " + validated.id());
      }
      edgeCount += validated.dependencies().size();
      if (edgeCount > 1000) {
        throw invalid("A workflow may contain at most 1000 dependency edges.");
      }
      tasks.add(validated);
    }
    validateGraph(tasks, identifiers);
    var canonicalTasks = tasks.stream().sorted(Comparator.comparing(TaskDefinition::id)).toList();
    try {
      byte[] canonicalRequest = mapper.writeValueAsBytes(new Submission(canonicalTasks));
      String hash =
          HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonicalRequest));
      return new ValidatedSubmission(canonicalTasks, hash);
    } catch (JsonProcessingException | NoSuchAlgorithmException exception) {
      throw new IllegalStateException("Cannot normalize workflow submission.", exception);
    }
  }

  private TaskDefinition validateTask(TaskDefinition task) {
    if (task == null || task.id() == null || !IDENTIFIER.matcher(task.id()).matches()) {
      throw invalid("Task id must contain 1-64 ASCII letters, digits, '.', '_', ':' or '-'.");
    }
    if (task.type() == null
        || !List.of("sum", "delay", "flaky", "db_write").contains(task.type())) {
      throw invalid("Unsupported task type. Allowed types are sum, delay, flaky and db_write.");
    }
    TaskPolicy policy = task.effectivePolicy();
    if (policy.maxAttempts() < 1
        || policy.maxAttempts() > 5
        || policy.timeoutMillis() < 100
        || policy.timeoutMillis() > 60000
        || policy.retryDelayMillis() < 50
        || policy.retryDelayMillis() > 5000) {
      throw invalid(
          "Policy requires maxAttempts 1-5, timeoutMillis 100-60000 and retryDelayMillis 50-5000.");
    }
    var dependencies = task.dependencies() == null ? List.<String>of() : task.dependencies();
    if (dependencies.size() > 99) {
      throw invalid("A task may depend on at most 99 other tasks.");
    }
    var uniqueDependencies = new HashSet<String>();
    for (String dependency : dependencies) {
      if (dependency == null || !IDENTIFIER.matcher(dependency).matches()) {
        throw invalid("Dependency ids must be valid task identifiers.");
      }
      if (dependency.equals(task.id())) {
        throw invalid("A task cannot depend on itself: " + task.id());
      }
      if (!uniqueDependencies.add(dependency)) {
        throw invalid("Duplicate dependency for task: " + task.id());
      }
    }
    var parameters = task.parameters();
    if (parameters == null || !parameters.isObject()) {
      throw invalid("Task parameters must be an object.");
    }
    var normalized = mapper.createObjectNode();
    if (!"sum".equals(task.type())) {
      switch (task.type()) {
        case "delay" -> {
          if (parameters.size() != 1) throw invalid("delay requires only millis.");
          normalized.put("millis", integer(parameters.get("millis"), 0, 60000, "millis"));
        }
        case "flaky" -> {
          if (parameters.size() != 1) throw invalid("flaky requires only failUntilAttempt.");
          normalized.put(
              "failUntilAttempt",
              integer(parameters.get("failUntilAttempt"), 0, 5, "failUntilAttempt"));
        }
        case "db_write" -> {
          if (!parameters.has("value")
              || parameters.size() > 2
              || (parameters.size() == 2 && !parameters.has("afterEffectMillis"))) {
            throw invalid("db_write requires value and optionally afterEffectMillis.");
          }
          normalized.put("value", integer(parameters.get("value"), -1000000, 1000000, "value"));
          int delay =
              parameters.has("afterEffectMillis")
                  ? integer(parameters.get("afterEffectMillis"), 0, 60000, "afterEffectMillis")
                  : 0;
          if (delay != 0) normalized.put("afterEffectMillis", delay);
        }
        default -> throw invalid("Unsupported task type.");
      }
      return new TaskDefinition(
          task.id(),
          task.type(),
          normalized,
          dependencies.stream().sorted().toList(),
          policy.equals(TaskPolicy.DEFAULT) ? null : policy);
    }
    if (parameters.size() != 1) {
      throw invalid("sum parameters must contain only numbers.");
    }
    var numbers = parameters.get("numbers");
    if (numbers == null || !numbers.isArray() || numbers.isEmpty() || numbers.size() > 1000) {
      throw invalid("numbers must be an array of 1-1000 integers.");
    }
    var normalizedNumbers = normalized.putArray("numbers");
    for (var number : numbers) {
      if (!number.isIntegralNumber()
          || !number.canConvertToLong()
          || number.longValue() < -1_000_000
          || number.longValue() > 1_000_000) {
        throw invalid("Each number must be an integer between -1000000 and 1000000.");
      }
      normalizedNumbers.add(number.longValue());
    }
    return new TaskDefinition(
        task.id(),
        task.type(),
        normalized,
        dependencies.stream().sorted().toList(),
        policy.equals(TaskPolicy.DEFAULT) ? null : policy);
  }

  private int integer(
      com.fasterxml.jackson.databind.JsonNode value, int minimum, int maximum, String name) {
    if (value == null
        || !value.isIntegralNumber()
        || !value.canConvertToInt()
        || value.intValue() < minimum
        || value.intValue() > maximum) {
      throw invalid(name + " must be an integer between " + minimum + " and " + maximum + ".");
    }
    return value.intValue();
  }

  private void validateGraph(List<TaskDefinition> tasks, HashSet<String> identifiers) {
    var remainingDependencies = new HashMap<String, Integer>();
    var dependents = new HashMap<String, List<String>>();
    var ready = new ArrayDeque<String>();
    for (var task : tasks) {
      remainingDependencies.put(task.id(), task.dependencies().size());
      if (task.dependencies().isEmpty()) {
        ready.add(task.id());
      }
      for (String dependency : task.dependencies()) {
        if (!identifiers.contains(dependency)) {
          throw invalid("Unknown dependency: " + dependency);
        }
        dependents.computeIfAbsent(dependency, id -> new ArrayList<>()).add(task.id());
      }
    }
    int visited = 0;
    while (!ready.isEmpty()) {
      String completed = ready.removeFirst();
      visited++;
      for (String dependent : dependents.getOrDefault(completed, List.of())) {
        int remaining = remainingDependencies.compute(dependent, (id, count) -> count - 1);
        if (remaining == 0) {
          ready.add(dependent);
        }
      }
    }
    if (visited != tasks.size()) {
      throw invalid("Workflow dependencies must not contain cycles.");
    }
  }

  private ResponseStatusException invalid(String message) {
    return new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
  }
}
