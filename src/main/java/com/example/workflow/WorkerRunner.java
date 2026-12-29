package com.example.workflow;

import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.mode", havingValue = "worker")
public class WorkerRunner implements ApplicationRunner {
  private final TaskExecutor executor;
  private final boolean once;
  private final long pollMillis;

  public WorkerRunner(
      TaskExecutor executor,
      @Value("${worker.once:false}") boolean once,
      @Value("${worker.poll-millis:500}") long pollMillis) {
    if (pollMillis < 50 || pollMillis > 60_000) {
      throw new IllegalArgumentException("worker.poll-millis must be between 50 and 60000.");
    }
    this.executor = executor;
    this.once = once;
    this.pollMillis = pollMillis;
  }

  @Override
  public void run(ApplicationArguments args) throws InterruptedException {
    String owner = UUID.randomUUID().toString();
    do {
      if (executor.isStopping()) return;
      boolean executed = executor.executeNext(owner);
      if (once) {
        return;
      }
      if (!executed) {
        Thread.sleep(pollMillis);
      }
    } while (!Thread.currentThread().isInterrupted());
  }
}
