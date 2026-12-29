package com.example.workflow;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class WorkflowModels {
  private WorkflowModels() {}

  public record Submission(List<TaskDefinition> tasks) {}

  public record TaskDefinition(
      String id,
      String type,
      JsonNode parameters,
      List<String> dependencies,
      @JsonInclude(JsonInclude.Include.NON_NULL) TaskPolicy policy) {
    public TaskDefinition(String id, String type, JsonNode parameters, List<String> dependencies) {
      this(id, type, parameters, dependencies, null);
    }

    public TaskPolicy effectivePolicy() {
      return policy == null ? TaskPolicy.DEFAULT : policy;
    }
  }

  public record TaskPolicy(int maxAttempts, int timeoutMillis, int retryDelayMillis) {
    public static final TaskPolicy DEFAULT = new TaskPolicy(1, 30000, 100);
  }

  public record ValidatedSubmission(List<TaskDefinition> tasks, String requestHash) {}

  public record SubmissionResult(UUID id, boolean created) {}

  public record TaskView(
      String id, String type, String state, JsonNode result, List<String> dependencies) {}

  public record WorkflowView(UUID id, String state, Instant createdAt, List<TaskView> tasks) {}

  public record AttemptView(
      UUID id,
      String taskId,
      int number,
      String owner,
      String state,
      Instant startedAt,
      Instant finishedAt,
      String errorCategory,
      String errorMessage,
      Instant leaseExpiresAt) {}

  public record Claim(
      UUID taskId,
      UUID workflowId,
      UUID attemptId,
      UUID token,
      String owner,
      TaskDefinition task,
      int number,
      Instant eligibleAt) {
    public Claim(
        UUID taskId,
        UUID workflowId,
        UUID attemptId,
        UUID token,
        String owner,
        TaskDefinition task) {
      this(taskId, workflowId, attemptId, token, owner, task, 1, Instant.now());
    }
  }

  public record DatabaseConfig(String url, String username, String password) {}

  public record ChildRequest(Claim claim, DatabaseConfig database, long parentPid) {}

  public record ChildOutcome(JsonNode result, String category, String message) {}

  public record ApiError(String code, String message) {}
}
