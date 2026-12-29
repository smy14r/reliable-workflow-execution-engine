package com.example.workflow;

import static com.example.workflow.WorkflowModels.*;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class WorkflowController {
  private final WorkflowRepository repository;
  private final SubmissionValidator validator;
  private final JdbcTemplate jdbc;

  public WorkflowController(
      WorkflowRepository repository, SubmissionValidator validator, JdbcTemplate jdbc) {
    this.repository = repository;
    this.validator = validator;
    this.jdbc = jdbc;
  }

  @PostMapping("/workflows")
  public ResponseEntity<SubmissionResult> submit(
      @RequestBody Submission submission, @RequestHeader("Idempotency-Key") String key) {
    SubmissionResult result = repository.submit(validator.validate(submission, key), key);
    return result.created()
        ? ResponseEntity.created(URI.create("/workflows/" + result.id())).body(result)
        : ResponseEntity.ok(result);
  }

  @GetMapping("/workflows/{id}")
  public WorkflowView get(@PathVariable UUID id) {
    return repository.get(id);
  }

  @GetMapping("/workflows/{id}/attempts")
  public List<AttemptView> attempts(
      @PathVariable UUID id,
      @RequestParam(defaultValue = "500") int limit,
      @RequestParam(defaultValue = "0") int offset) {
    return repository.attempts(id, limit, offset);
  }

  @PostMapping("/workflows/{id}/cancel")
  public WorkflowView cancel(@PathVariable UUID id) {
    return repository.cancel(id);
  }

  @GetMapping("/health/live")
  public Map<String, String> live() {
    return Map.of("status", "UP");
  }

  @GetMapping("/health/ready")
  public Map<String, String> ready() {
    jdbc.queryForObject("SELECT 1", Integer.class);
    return Map.of("status", "UP");
  }
}
