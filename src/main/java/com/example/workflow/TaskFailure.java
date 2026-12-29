package com.example.workflow;

public final class TaskFailure extends RuntimeException {
  private final String category;

  public TaskFailure(String category, String message) {
    super(message);
    this.category = category;
  }

  public String category() {
    return category;
  }
}
