package com.example.workflow;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class TaskExecutorTest {
  private final WorkflowRepository repository = mock(WorkflowRepository.class);
  private final ChildTaskRunner children = mock(ChildTaskRunner.class);
  private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
  private final TaskExecutor executor = new TaskExecutor(repository, children, metrics);
  private final ObjectMapper mapper = new ObjectMapper();
  private final WorkflowModels.Claim claim =
      new WorkflowModels.Claim(
          UUID.randomUUID(),
          UUID.randomUUID(),
          UUID.randomUUID(),
          UUID.randomUUID(),
          "worker",
          new WorkflowModels.TaskDefinition("t", "sum", mapper.createObjectNode(), List.of()));

  @Test
  void onlyReportsSuccessAfterDurableCompletion() {
    var result = mapper.createObjectNode().put("sum", 6);
    when(repository.claim("worker")).thenReturn(Optional.of(claim));
    when(children.execute(claim)).thenReturn(result);
    assertTrue(executor.executeNext("worker"));
    var order = inOrder(repository, children);
    order.verify(repository).claim("worker");
    order.verify(children).execute(claim);
    order.verify(repository).succeed(claim, result);
    assertEquals(1, metrics.counter("workflow.attempts", "outcome", "succeeded").count());
  }

  @Test
  void recordsHandlerFailureAsPermanentWithoutRetrying() {
    when(repository.claim("worker")).thenReturn(Optional.of(claim));
    when(children.execute(claim))
        .thenThrow(new TaskFailure("permanent", "Controlled task failure."));
    assertTrue(executor.executeNext("worker"));
    verify(repository).fail(claim, "permanent", "Controlled task failure.");
    verify(repository, never()).succeed(any(), any());
    assertEquals(1, metrics.counter("workflow.attempts", "outcome", "failed").count());
  }

  @Test
  void persistenceFailureCannotBecomeHandlerFailureOrFalseSuccess() {
    var result = mapper.createObjectNode().put("sum", 6);
    when(repository.claim("worker")).thenReturn(Optional.of(claim));
    when(children.execute(claim)).thenReturn(result);
    doThrow(new DataAccessResourceFailureException("database unavailable"))
        .when(repository)
        .succeed(claim, result);
    assertThrows(DataAccessResourceFailureException.class, () -> executor.executeNext("worker"));
    verify(repository, never()).fail(any(), any(), any());
    assertNull(metrics.find("workflow.attempts").counter());
  }

  @Test
  void idleWorkerDoesNotExecuteAHandler() {
    when(repository.claim("worker")).thenReturn(Optional.empty());
    assertFalse(executor.executeNext("worker"));
    verify(children, never()).execute(any());
  }

  @Test
  void expiredOwnershipCannotBeReportedAsSuccess() {
    when(repository.claim("worker")).thenReturn(Optional.of(claim));
    when(children.execute(claim)).thenThrow(new LeaseLostException());
    assertTrue(executor.executeNext("worker"));
    verify(repository, never()).succeed(any(), any());
    verify(repository, never()).fail(any(), any(), any());
    assertNull(metrics.find("workflow.attempts").tag("outcome", "succeeded").counter());
  }
}
