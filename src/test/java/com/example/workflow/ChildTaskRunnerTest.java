package com.example.workflow;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ChildTaskRunnerTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void controlStopsChildEvenWhenHeartbeatDatabaseCallIsBlocked(boolean shutdown) throws Exception {
    var mapper = new ObjectMapper().findAndRegisterModules();
    var repository = mock(WorkflowRepository.class);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var claim =
        new WorkflowModels.Claim(
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            "worker",
            new WorkflowModels.TaskDefinition(
                "delay",
                "delay",
                mapper.readTree("{\"millis\":60000}"),
                List.of(),
                new WorkflowModels.TaskPolicy(1, 500, 100)),
            1,
            Instant.now());
    when(repository.heartbeat(claim))
        .thenAnswer(
            invocation -> {
              entered.countDown();
              assertTrue(release.await(5, TimeUnit.SECONDS));
              return true;
            });
    var runner =
        new ChildTaskRunner(
            mapper, repository, "jdbc:postgresql://unused/workflow", "unused", "unused");
    var pool = Executors.newSingleThreadExecutor();
    try {
      var execution = pool.submit(() -> runner.execute(claim));
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      var handles = ProcessHandle.current().children().toList();
      assertFalse(handles.isEmpty());
      if (shutdown) runner.stop();
      for (ProcessHandle handle : handles) {
        handle.onExit().get(3, TimeUnit.SECONDS);
        assertFalse(handle.isAlive());
      }
      assertFalse(execution.isDone(), "Blocked heartbeat should still be waiting");
      release.countDown();
      var failure =
          assertThrows(
              java.util.concurrent.ExecutionException.class,
              () -> execution.get(5, TimeUnit.SECONDS));
      assertInstanceOf(TaskFailure.class, failure.getCause());
      assertEquals(
          shutdown ? "shutdown" : "timeout", ((TaskFailure) failure.getCause()).category());
      assertEquals(0, runner.activeChildren());
    } finally {
      release.countDown();
      runner.stop();
      runner.close();
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
  }
}
