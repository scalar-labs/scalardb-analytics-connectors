package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Timeouts, cancellation, and closes racing metadata requests, in a JVM of its own. A name {@code
 * block} makes the test Connector's catalog read block until the request is stopped. A close that
 * freed a handle a request still uses would crash the JVM, so these tests pass only if every race
 * ends in a result or a Java exception.
 */
class MetadataCancellationTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));
  /** Long enough never to end a request that a test stops otherwise. */
  private static final Duration LONG = Duration.ofSeconds(60);
  /** How long a test waits for a thread to reach a state. */
  private static final long WAIT_SECONDS = 30;

  private static final NameFilter BLOCK = NameFilter.of("block");

  private static DataSource dataSource;

  @BeforeAll
  static void open() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    dataSource = LIBRARY.openDataSource("test", Map.of("label", "java-cancellation"));
  }

  @AfterAll
  static void close() {
    dataSource.close();
  }

  @Test
  void aRequestThatExceedsItsTimeoutIsStopped() {
    try (Session session = dataSource.openSession()) {
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> session.listNamespaces(BLOCK, Duration.ofMillis(50)));
      assertEquals(ErrorKind.TIMEOUT, error.kind());
      assertTrue(error.isRetryable());
    }
    try (Session session = dataSource.openSession()) {
      // A duration below a millisecond is rounded up, not to 0, which would set no limit.
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () ->
                  session.readTableMetadata(
                      List.of(List.of("test", "block")), Duration.ofNanos(1)));
      assertEquals(ErrorKind.TIMEOUT, error.kind());
    }
  }

  @Test
  void aCancellationCancelledBeforehandStopsEveryRequestGivenIt() {
    try (Session session = dataSource.openSession();
        Cancellation cancellation = LIBRARY.createCancellation()) {
      cancellation.cancel();
      // Cancelling again does nothing more.
      cancellation.cancel();
      for (int i = 0; i < 2; i++) {
        ConnectorException error =
            assertThrows(
                ConnectorException.class,
                () ->
                    session.readTableMetadata(
                        List.of(List.of("test", "public", "orders")), LONG, cancellation));
        assertEquals(ErrorKind.CANCELLATION, error.kind());
      }
    }
  }

  @Test
  void aCancellationStopsRunningRequestsFromAnotherThread() throws Exception {
    try (Session first = dataSource.openSession();
        Session second = dataSource.openSession();
        Cancellation cancellation = LIBRARY.createCancellation()) {
      // One cancellation stops requests on two sessions.
      Background<List<TableEntry>> tables =
          new Background<>(() -> first.listTables(NameFilter.all(), BLOCK, LONG, cancellation));
      Background<TableMetadataResult> metadata =
          new Background<>(
              () ->
                  second.readTableMetadata(
                      List.of(List.of("test", "public", "orders"), List.of("test", "block")),
                      LONG,
                      cancellation));
      tables.awaitNative("tableList");
      metadata.awaitNative("tableMetadata");

      cancellation.cancel();

      assertEquals(ErrorKind.CANCELLATION, tables.failure().kind());
      assertEquals(ErrorKind.CANCELLATION, metadata.failure().kind());
    }
  }

  @Test
  void aRequestWithoutACancellationIsUnaffectedByOthers() {
    try (Session session = dataSource.openSession();
        Cancellation cancellation = LIBRARY.createCancellation()) {
      cancellation.cancel();
      assertEquals(3, session.listNamespaces(NameFilter.all(), LONG).size());
      try (Cancellation other = LIBRARY.createCancellation()) {
        assertEquals(3, session.listNamespaces(NameFilter.all(), LONG, other).size());
      }
    }
  }

  @Test
  void requestsAfterACloseThrowWithoutReachingTheLibrary() {
    Session session = dataSource.openSession();
    Cancellation cancellation = LIBRARY.createCancellation();
    cancellation.close();
    cancellation.close();
    assertEquals("Cancellation{closed}", cancellation.toString());
    IllegalStateException closedCancellation =
        assertThrows(
            IllegalStateException.class,
            () -> session.listNamespaces(NameFilter.all(), LONG, cancellation));
    assertEquals("the cancellation is closed", closedCancellation.getMessage());
    // No request can run with a closed cancellation, so cancelling it does nothing.
    cancellation.cancel();

    session.close();
    IllegalStateException closedSession =
        assertThrows(
            IllegalStateException.class,
            () -> session.listTables(NameFilter.all(), NameFilter.all(), LONG));
    assertEquals("the session is closed", closedSession.getMessage());
    assertThrows(
        IllegalStateException.class,
        () -> session.readTableMetadata(List.of(List.of("test", "public", "orders")), LONG));
  }

  @Test
  void aSessionOutlivingItsDataSourceIsAnInvalidState() {
    DataSource parent = LIBRARY.openDataSource("test", Map.of("label", "java-parent-first"));
    Session session = parent.openSession();
    parent.close();
    ConnectorException error =
        assertThrows(
            ConnectorException.class, () -> session.listNamespaces(NameFilter.all(), LONG));
    assertEquals(ErrorKind.INVALID_STATE, error.kind());
    session.close();
  }

  @Test
  void aSessionCloseWaitsForTheRunningRequest() throws Exception {
    Session session = dataSource.openSession();
    try (Cancellation cancellation = LIBRARY.createCancellation()) {
      Background<List<NamespaceEntry>> request =
          new Background<>(() -> session.listNamespaces(BLOCK, LONG, cancellation));
      request.awaitNative("namespaceList");
      Background<Void> close =
          new Background<>(
              () -> {
                session.close();
                return null;
              });
      close.awaitWaiting();

      cancellation.cancel();

      assertEquals(ErrorKind.CANCELLATION, request.failure().kind());
      close.result();
      assertThrows(
          IllegalStateException.class, () -> session.listNamespaces(NameFilter.all(), LONG));
    }
  }

  @Test
  void aCancelIsNotHeldUpByACancellationCloseWaitingForTheRequest() throws Exception {
    try (Session session = dataSource.openSession()) {
      Cancellation cancellation = LIBRARY.createCancellation();
      Background<List<NamespaceEntry>> request =
          new Background<>(() -> session.listNamespaces(BLOCK, LONG, cancellation));
      request.awaitNative("namespaceList");
      // The close waits for the request, which only the cancel below stops.
      Background<Void> close =
          new Background<>(
              () -> {
                cancellation.close();
                return null;
              });
      close.awaitWaiting();

      assertTimeoutPreemptively(Duration.ofSeconds(WAIT_SECONDS), cancellation::cancel);

      assertEquals(ErrorKind.CANCELLATION, request.failure().kind());
      close.result();
      assertEquals("Cancellation{closed}", cancellation.toString());
    }
  }

  @Test
  void closesAndCancelsRacingRequestsEndEveryCallCleanly() throws Exception {
    for (int round = 0; round < 50; round++) {
      Cancellation cancellation = LIBRARY.createCancellation();
      List<Session> sessions = new ArrayList<>();
      List<Background<Integer>> requesters = new ArrayList<>();
      // One thread per session, as "Units and concurrency" requires; half share the cancellation.
      for (int i = 0; i < 4; i++) {
        Session session = dataSource.openSession();
        sessions.add(session);
        boolean withCancellation = i % 2 == 0;
        requesters.add(
            new Background<>(
                () -> {
                  int calls = 0;
                  while (true) {
                    calls++;
                    try {
                      if (withCancellation) {
                        session.listTables(NameFilter.all(), NameFilter.all(), LONG, cancellation);
                      } else {
                        session.readTableMetadata(
                            List.of(List.of("test", "public", "orders")), LONG);
                      }
                    } catch (IllegalStateException e) {
                      return calls;
                    } catch (ConnectorException e) {
                      // Cancelled, or refused by a session the connector made unusable after a
                      // cancellation; the thread keeps racing the closes.
                      if (e.kind() != ErrorKind.CANCELLATION
                          && e.kind() != ErrorKind.INVALID_STATE) {
                        throw e;
                      }
                    }
                  }
                }));
      }
      Background<Void> cancels =
          new Background<>(
              () -> {
                for (int i = 0; i < 100; i++) {
                  cancellation.cancel();
                }
                return null;
              });
      cancellation.close();
      for (Session session : sessions) {
        session.close();
      }
      cancels.result();
      for (Background<Integer> requester : requesters) {
        assertTrue(requester.result() > 0);
      }
    }
  }

  /** A call running on a thread of its own, which the test can observe. */
  private static final class Background<T> {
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

    private void await(java.util.function.BooleanSupplier condition, String what) {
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
}
