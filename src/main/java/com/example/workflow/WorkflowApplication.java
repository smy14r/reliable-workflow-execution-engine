package com.example.workflow;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class WorkflowApplication {
  public static void main(String[] args) throws Exception {
    if (java.util.Arrays.asList(args).contains("--app.mode=child")) {
      ChildTaskMain.main(args);
      return;
    }
    SpringApplication application = new SpringApplication(WorkflowApplication.class);
    for (String argument : args) {
      if (argument.equals("--app.mode=worker")) {
        application.setWebApplicationType(WebApplicationType.NONE);
      }
    }
    var context = application.run(args);
    if ("worker".equals(context.getEnvironment().getProperty("app.mode"))
        && context.getEnvironment().getProperty("worker.once", Boolean.class, false)) {
      context.close();
    }
  }
}
