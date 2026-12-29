package com.example.workflow;

import java.util.Arrays;

public final class WorkerApplication {
  private WorkerApplication() {}

  public static void main(String[] args) throws Exception {
    String[] workerArgs = Arrays.copyOf(args, args.length + 1);
    workerArgs[args.length] = "--app.mode=worker";
    WorkflowApplication.main(workerArgs);
  }
}
