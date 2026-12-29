package com.example.workflow;

import static com.example.workflow.WorkflowModels.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

public final class ChildTaskMain {
  private ChildTaskMain() {}

  public static void main(String[] args) throws Exception {
    var mapper = new ObjectMapper().findAndRegisterModules();
    ChildRequest request = mapper.readValue(System.in, ChildRequest.class);
    var parent =
        ProcessHandle.of(request.parentPid())
            .orElseThrow(() -> new IllegalStateException("Parent worker no longer exists."));
    parent.onExit().thenRun(() -> Runtime.getRuntime().halt(70));
    Claim claim = request.claim();
    ChildOutcome outcome;
    try {
      var result = new TaskHandlers(mapper).execute(claim.task(), claim.number());
      if ("db_write".equals(claim.task().type())) {
        DatabaseConfig database = request.database();
        var dataSource =
            new DriverManagerDataSource(database.url(), database.username(), database.password());
        var properties = new java.util.Properties();
        properties.setProperty("connectTimeout", "3");
        properties.setProperty("socketTimeout", "5");
        dataSource.setConnectionProperties(properties);
        var jdbc = new JdbcTemplate(dataSource);
        jdbc.setQueryTimeout(5);
        var repository =
            new WorkflowRepository(
                jdbc,
                new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
                mapper);
        repository.recordEffect(claim, result.get("value").asLong());
        Thread.sleep(claim.task().parameters().path("afterEffectMillis").asInt());
      }
      outcome = new ChildOutcome(result, null, null);
    } catch (TaskFailure failure) {
      outcome = new ChildOutcome(null, failure.category(), failure.getMessage());
    } catch (LeaseLostException exception) {
      outcome = new ChildOutcome(null, "ownership_lost", exception.getMessage());
    }
    mapper.writeValue(System.out, outcome);
  }
}
