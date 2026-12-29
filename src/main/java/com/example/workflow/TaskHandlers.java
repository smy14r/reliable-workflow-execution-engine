package com.example.workflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class TaskHandlers {
  private final ObjectMapper mapper;

  public TaskHandlers(ObjectMapper mapper) {
    this.mapper = mapper;
  }

  public JsonNode execute(WorkflowModels.TaskDefinition task) {
    return execute(task, 1);
  }

  public JsonNode execute(WorkflowModels.TaskDefinition task, int attempt) {
    switch (task.type()) {
      case "delay" -> {
        try {
          Thread.sleep(task.parameters().get("millis").asInt());
        } catch (InterruptedException exception) {
          Thread.currentThread().interrupt();
          throw new TaskFailure("shutdown", "Task was interrupted.");
        }
        return mapper
            .createObjectNode()
            .put("delayedMillis", task.parameters().get("millis").asInt());
      }
      case "flaky" -> {
        if (attempt <= task.parameters().get("failUntilAttempt").asInt()) {
          throw new TaskFailure("transient", "Controlled transient task failure.");
        }
        return mapper.createObjectNode().put("attempt", attempt);
      }
      case "db_write" -> {
        return mapper.createObjectNode().put("value", task.parameters().get("value").asLong());
      }
      case "sum" -> {}
      default -> throw new TaskFailure("permanent", "Stored task type is not allowlisted.");
    }
    long sum = 0;
    for (var number : task.parameters().get("numbers")) {
      sum = Math.addExact(sum, number.longValue());
    }
    return mapper.createObjectNode().put("sum", sum);
  }
}
