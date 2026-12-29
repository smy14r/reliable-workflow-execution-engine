package com.example.workflow;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;

@RestControllerAdvice
public class ApiExceptionHandler {
  private static final Logger LOG = LoggerFactory.getLogger(ApiExceptionHandler.class);

  @ExceptionHandler(ResponseStatusException.class)
  public ResponseEntity<WorkflowModels.ApiError> requestError(ResponseStatusException exception) {
    String code =
        switch (exception.getStatusCode().value()) {
          case 404 -> "not_found";
          case 409 -> "idempotency_conflict";
          default -> "invalid_request";
        };
    return ResponseEntity.status(exception.getStatusCode())
        .body(new WorkflowModels.ApiError(code, exception.getReason()));
  }

  @ExceptionHandler({
    HttpMessageNotReadableException.class,
    MissingRequestHeaderException.class,
    MethodArgumentTypeMismatchException.class
  })
  public ResponseEntity<WorkflowModels.ApiError> malformedRequest() {
    return ResponseEntity.badRequest()
        .body(
            new WorkflowModels.ApiError(
                "invalid_request",
                "Malformed request, invalid identifier, or missing Idempotency-Key."));
  }

  @ExceptionHandler({
    DataAccessException.class,
    CannotCreateTransactionException.class,
    TransactionSystemException.class
  })
  public ResponseEntity<WorkflowModels.ApiError> persistenceUnavailable(
      RuntimeException exception) {
    LOG.error("Database operation failed; no durable success confirmed", exception);
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
        .body(
            new WorkflowModels.ApiError(
                "persistence_unavailable",
                "Persistence is unavailable; retry with the same Idempotency-Key."));
  }
}
