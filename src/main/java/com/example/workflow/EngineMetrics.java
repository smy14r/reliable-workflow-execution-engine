package com.example.workflow;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class EngineMetrics {
  public EngineMetrics(JdbcTemplate jdbc, MeterRegistry metrics) {
    for (String state : java.util.List.of("pending", "ready", "retry_wait", "running")) {
      Gauge.builder(
              "workflow.queue.depth",
              jdbc,
              database ->
                  database.queryForObject(
                      "SELECT count(*) FROM tasks WHERE state = ?", Long.class, state))
          .tag("state", state)
          .register(metrics);
    }
    Gauge.builder(
            "workflow.queue.oldest.eligible.age.seconds",
            jdbc,
            database ->
                database.queryForObject(
                    """
            SELECT COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - min(next_eligible_at)), 0)
            FROM tasks WHERE state IN ('ready','retry_wait') AND next_eligible_at <= clock_timestamp()
            """,
                    Double.class))
        .register(metrics);
    Gauge.builder(
            "workflow.effects",
            jdbc,
            database -> database.queryForObject("SELECT count(*) FROM task_effects", Long.class))
        .register(metrics);
    Gauge.builder(
            "workflow.completion.mean.latency.seconds",
            jdbc,
            database ->
                database.queryForObject(
                    """
                SELECT COALESCE(AVG(EXTRACT(EPOCH FROM outcome.finished_at - w.created_at)), 0)
                FROM workflows w JOIN (
                  SELECT t.workflow_id, MAX(a.finished_at) AS finished_at
                  FROM tasks t JOIN attempts a ON a.task_id = t.id GROUP BY t.workflow_id
                ) outcome ON outcome.workflow_id = w.id
                WHERE w.state IN ('succeeded', 'failed', 'cancelled')
                """,
                    Double.class))
        .register(metrics);
    for (String state : java.util.List.of("running", "succeeded", "failed", "cancelled")) {
      Gauge.builder(
              "workflow.attempt.count",
              jdbc,
              database ->
                  database.queryForObject(
                      "SELECT count(*) FROM attempts WHERE state = ?", Long.class, state))
          .tag("state", state)
          .register(metrics);
    }
    for (String category :
        java.util.List.of("transient", "permanent", "timeout", "lease_expired", "shutdown")) {
      Gauge.builder(
              "workflow.attempt.failure.count",
              jdbc,
              database ->
                  database.queryForObject(
                      "SELECT count(*) FROM attempts WHERE error_category = ?",
                      Long.class,
                      category))
          .tag("category", category)
          .register(metrics);
    }
  }
}
