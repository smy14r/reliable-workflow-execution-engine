package com.example.workflow;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.mode", havingValue = "worker")
public class WorkerMetricsServer {
  private static final Logger LOG = LoggerFactory.getLogger(WorkerMetricsServer.class);
  private final HttpServer server;

  public WorkerMetricsServer(
      PrometheusMeterRegistry metrics,
      JdbcTemplate jdbc,
      @Value("${worker.metrics-bind:127.0.0.1}") String bind,
      @Value("${worker.metrics-port:9091}") int port)
      throws IOException {
    server = HttpServer.create(new InetSocketAddress(bind, port), 16);
    server.createContext(
        "/",
        exchange -> {
          int status = 200;
          String body;
          String contentType = "application/json";
          if (!"GET".equals(exchange.getRequestMethod())) {
            status = 405;
            body = "{\"error\":\"method_not_allowed\"}";
          } else {
            switch (exchange.getRequestURI().getPath()) {
              case "/metrics" -> {
                body = metrics.scrape();
                contentType = "text/plain; version=0.0.4; charset=utf-8";
              }
              case "/health/live" -> body = "{\"status\":\"UP\"}";
              case "/health/ready" -> {
                try {
                  jdbc.queryForObject("SELECT 1", Integer.class);
                  body = "{\"status\":\"UP\"}";
                } catch (DataAccessException exception) {
                  LOG.error("Worker readiness database check failed", exception);
                  status = 503;
                  body = "{\"status\":\"DOWN\"}";
                }
              }
              default -> {
                status = 404;
                body = "{\"error\":\"not_found\"}";
              }
            }
          }
          byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", contentType);
          exchange.sendResponseHeaders(status, bytes.length);
          try (var output = exchange.getResponseBody()) {
            output.write(bytes);
          }
        });
    server.start();
    LOG.info("Worker health and metrics server started on {}", server.getAddress());
  }

  @PreDestroy
  public void close() {
    server.stop(0);
  }
}
