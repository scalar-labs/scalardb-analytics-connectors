package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/** A call running on a thread of its own, which a test can observe. */
final class Background<T> {
  /** How long a test waits for a thread to reach a state, or for its result. */
  static final long WAIT_SECONDS = 30;

  private final CompletableFuture<T> result = new CompletableFuture<>();
  private final Thread thread;

  Background(Callable<T> call) {
    thread =
        new Thread(
            () -> {
              try {
                result.complete(call.call());
              } catch (Throwable e) {
                result.completeExceptionally(e);
              }
            });
    thread.setDaemon(true);
    thread.start();
  }

  /**
   * Waits until the thread runs the named native method. A request then may not have reached
   * the library's own cancellation check yet, but a cancellation given before that check stops
   * the request too, so the outcome is the same.
   */
  void awaitNative(String method) {
    await(
        () -> {
          StackTraceElement[] stack = thread.getStackTrace();
          return stack.length > 0
              && stack[0].isNativeMethod()
              && stack[0].getMethodName().equals(method);
        },
        "the thread to call " + method);
  }

  /** Waits until the thread waits, as a close does for the calls running on its handle. */
  void awaitWaiting() {
    await(() -> thread.getState() == Thread.State.WAITING, "the thread to wait");
  }

  private void await(BooleanSupplier condition, String what) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
    while (!condition.getAsBoolean()) {
      assertTrue(!result.isDone(), "the thread ended before " + what + ": " + result);
      assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
  }

  T result() throws Exception {
    try {
      return result.get(WAIT_SECONDS, TimeUnit.SECONDS);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception) {
        throw (Exception) e.getCause();
      }
      throw e;
    }
  }

  ConnectorException failure() throws Exception {
    try {
      T value = result.get(WAIT_SECONDS, TimeUnit.SECONDS);
      throw new AssertionError("the call returned " + value);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof ConnectorException) {
        return (ConnectorException) e.getCause();
      }
      throw e;
    }
  }
}
