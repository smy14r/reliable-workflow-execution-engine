package com.example.workflow;

public final class LeaseLostException extends IllegalStateException {
  public LeaseLostException() {
    super("Durable ownership rejected: lease expired, task cancelled, or claim replaced.");
  }
}
