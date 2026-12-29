package com.example.workflow;

import com.fasterxml.jackson.databind.JsonNode;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class TaskExecutor {
  private static final Logger LOG = LoggerFactory.getLogger(TaskExecutor.class);
  private final WorkflowRepository repository;
  private final ChildTaskRunner children;
  private final MeterRegistry metrics;
  private final AtomicInteger active = new AtomicInteger();
  private final Object shutdownMonitor = new Object();

  public TaskExecutor(
      WorkflowRepository repository, ChildTaskRunner children, MeterRegistry metrics) {
    this.repository = repository;
    this.children = children;
    this.metrics = metrics;
    metrics.gauge("workflow.active.execution", children, ChildTaskRunner::activeChildren);
  }

  public boolean executeNext(String owner) {
    synchronized (shutdownMonitor) {
      if (children.isStopping()) return false;
      active.incrementAndGet();
    }
    try {
      return executeClaim(owner);
    } finally {
      active.decrementAndGet();
      synchronized (shutdownMonitor) {
        shutdownMonitor.notifyAll();
      }
    }
  }

  private boolean executeClaim(String owner) {
    var candidate = repository.claim(owner);
    if (candidate.isEmpty()) {
      return false;
    }
    var claim = candidate.get();
    Duration queueWait = Duration.between(claim.eligibleAt(), Instant.now());
    metrics.timer("workflow.queue.wait").record(queueWait.isNegative() ? Duration.ZERO : queueWait);
    LOG.atInfo()
        .addKeyValue("workflowId", claim.workflowId())
        .addKeyValue("taskId", claim.taskId())
        .addKeyValue("attemptId", claim.attemptId())
        .addKeyValue("workerId", owner)
        .log("Task claimed");
    Timer.Sample duration = Timer.start(metrics);
    JsonNode result;
    try {
      result = children.execute(claim);
    } catch (LeaseLostException exception) {
      LOG.atWarn()
          .addKeyValue("attemptId", claim.attemptId())
          .log("Child stopped after ownership loss");
      recordOutcome(duration, "ownership_lost");
      return true;
    } catch (TaskFailure exception) {
      LOG.atError()
          .addKeyValue("workflowId", claim.workflowId())
          .addKeyValue("taskId", claim.taskId())
          .addKeyValue("attemptId", claim.attemptId())
          .addKeyValue("workerId", owner)
          .setCause(exception)
          .log("Task handler failed");
      try {
        repository.fail(claim, exception.category(), exception.getMessage());
      } catch (LeaseLostException lost) {
        LOG.atWarn()
            .addKeyValue("attemptId", claim.attemptId())
            .log("Failure update rejected after ownership loss");
        recordOutcome(duration, "ownership_lost");
        return true;
      }
      recordOutcome(duration, "failed");
      return true;
    }
    try {
      repository.succeed(claim, result);
    } catch (LeaseLostException exception) {
      LOG.atWarn()
          .addKeyValue("attemptId", claim.attemptId())
          .log("Completion rejected after ownership loss");
      recordOutcome(duration, "ownership_lost");
      return true;
    }
    recordOutcome(duration, "succeeded");
    LOG.atInfo()
        .addKeyValue("workflowId", claim.workflowId())
        .addKeyValue("taskId", claim.taskId())
        .addKeyValue("attemptId", claim.attemptId())
        .addKeyValue("workerId", owner)
        .log("Task completion committed");
    return true;
  }

  public boolean isStopping() {
    return children.isStopping();
  }

  @PreDestroy
  public void shutdown() throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    synchronized (shutdownMonitor) {
      children.stop();
      while (active.get() > 0 && System.nanoTime() < deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining > 0) TimeUnit.NANOSECONDS.timedWait(shutdownMonitor, remaining);
      }
    }
    if (active.get() > 0) {
      LOG.warn("Shutdown grace expired; durable leases will recover unfinished attempts");
    }
  }

  private void recordOutcome(Timer.Sample duration, String outcome) {
    duration.stop(metrics.timer("workflow.execution.duration", "outcome", outcome));
    metrics.counter("workflow.attempts", "outcome", outcome).increment();
  }
}
