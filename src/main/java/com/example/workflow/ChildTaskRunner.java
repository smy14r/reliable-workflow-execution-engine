package com.example.workflow;

import static com.example.workflow.WorkflowModels.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.system.ApplicationHome;
import org.springframework.stereotype.Component;

@Component
public class ChildTaskRunner {
  private static final Logger LOG = LoggerFactory.getLogger(ChildTaskRunner.class);
  private final ObjectMapper mapper;
  private final WorkflowRepository repository;
  private final DatabaseConfig database;
  private final AtomicBoolean stopping = new AtomicBoolean();
  private final Map<UUID, Process> children = new ConcurrentHashMap<>();
  private final ScheduledExecutorService watchdog =
      Executors.newSingleThreadScheduledExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "task-deadline-watchdog");
            thread.setDaemon(true);
            return thread;
          });

  public ChildTaskRunner(
      ObjectMapper mapper,
      WorkflowRepository repository,
      @Value("${spring.datasource.url}") String url,
      @Value("${spring.datasource.username}") String username,
      @Value("${spring.datasource.password}") String password) {
    this.mapper = mapper;
    this.repository = repository;
    this.database = new DatabaseConfig(url, username, password);
  }

  public JsonNode execute(Claim claim) {
    long started = System.nanoTime();
    long deadline =
        started + TimeUnit.MILLISECONDS.toNanos(claim.task().effectivePolicy().timeoutMillis());
    long nextHeartbeat = started;
    Process child = null;
    ScheduledFuture<?> deadlineTask = null;
    try {
      if (stopping.get()) throw new TaskFailure("shutdown", "Worker is stopping.");
      child = new ProcessBuilder(command()).redirectError(ProcessBuilder.Redirect.INHERIT).start();
      children.put(claim.attemptId(), child);
      Process launched = child;
      deadlineTask =
          watchdog.schedule(
              () -> {
                if (launched.isAlive()) launched.destroyForcibly();
              },
              Math.max(0, deadline - System.nanoTime()),
              TimeUnit.NANOSECONDS);
      try (var input = child.getOutputStream()) {
        mapper.writeValue(input, new ChildRequest(claim, database, ProcessHandle.current().pid()));
      }
      while (true) {
        checkControl(deadline);
        if (System.nanoTime() >= nextHeartbeat) {
          if (!repository.heartbeat(claim)) throw new LeaseLostException();
          nextHeartbeat = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
        }
        if (child.waitFor(100, TimeUnit.MILLISECONDS)) {
          checkControl(deadline);
          break;
        }
      }
      if (child.exitValue() != 0) {
        throw new TaskFailure(
            "transient",
            "Child JVM exited without a confirmed outcome; exit code " + child.exitValue() + ".");
      }
      byte[] output = child.getInputStream().readNBytes(16385);
      if (output.length > 16384)
        throw new TaskFailure("permanent", "Child JVM exceeded the result protocol limit.");
      ChildOutcome outcome = mapper.readValue(output, ChildOutcome.class);
      if ("ownership_lost".equals(outcome.category())) throw new LeaseLostException();
      if (outcome.category() != null) throw new TaskFailure(outcome.category(), outcome.message());
      if (outcome.result() == null)
        throw new TaskFailure("permanent", "Child JVM returned no result.");
      return outcome.result();
    } catch (JsonProcessingException exception) {
      checkControl(deadline);
      LOG.error("Child JVM protocol failed", exception);
      throw new TaskFailure("permanent", "Child JVM protocol failed.");
    } catch (IOException exception) {
      checkControl(deadline);
      LOG.error("Child JVM I/O failed", exception);
      throw new TaskFailure("transient", "Child JVM I/O failed.");
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      throw new TaskFailure("shutdown", "Worker thread was interrupted.");
    } finally {
      if (deadlineTask != null) deadlineTask.cancel(false);
      if (child != null) {
        terminate(child);
        children.remove(claim.attemptId());
      }
    }
  }

  private void checkControl(long deadline) {
    if (stopping.get()) throw new TaskFailure("shutdown", "Worker stopped active child execution.");
    if (System.nanoTime() >= deadline)
      throw new TaskFailure("timeout", "Child JVM execution deadline exceeded.");
  }

  private java.util.List<String> command() {
    var command = new ArrayList<String>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-Xmx64m");
    var source = new ApplicationHome(WorkflowApplication.class).getSource();
    if (source != null && source.isFile()) {
      command.add("-jar");
      command.add(source.getAbsolutePath());
    } else {
      command.add("-cp");
      command.add(
          System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
      command.add(WorkflowApplication.class.getName());
    }
    command.add("--app.mode=child");
    return command;
  }

  static void terminate(Process child) {
    if (!child.isAlive()) return;
    boolean interrupted = Thread.interrupted();
    try {
      child.destroy();
      try {
        if (child.waitFor(250, TimeUnit.MILLISECONDS)) return;
      } catch (InterruptedException exception) {
        interrupted = true;
      }
      child.destroyForcibly();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      while (child.isAlive() && System.nanoTime() < deadline) {
        try {
          child.waitFor(100, TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
          interrupted = true;
        }
      }
      if (child.isAlive())
        throw new IllegalStateException("Cannot confirm termination of child PID " + child.pid());
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  public void stop() {
    stopping.set(true);
    for (Process child : children.values()) {
      child.destroy();
      watchdog.schedule(
          () -> {
            if (child.isAlive()) child.destroyForcibly();
          },
          250,
          TimeUnit.MILLISECONDS);
    }
  }

  @PreDestroy
  public void close() {
    watchdog.shutdownNow();
  }

  public boolean isStopping() {
    return stopping.get();
  }

  int activeChildren() {
    return children.size();
  }
}
