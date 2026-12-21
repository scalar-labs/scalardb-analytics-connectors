package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.Types.MinorType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Reads from the test Connector, consumed through Arrow Java's C Data interface as a caller would,
 * in a JVM of its own. The allocator is closed last, which fails if a batch or a stream was not
 * released. A close that freed what a pull still uses would crash the JVM, so the race tests pass
 * only if every race ends in a result or a Java exception.
 */
class ReadTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));
  /** Long enough never to end a read that a test stops otherwise. */
  private static final Duration LONG = Duration.ofSeconds(60);
  /** The native method of Arrow Java that pulls a stream. */
  private static final String PULL = "getNextArrayStream";

  private static final BufferAllocator ALLOCATOR = new RootAllocator();
  private static DataSource dataSource;

  @BeforeAll
  static void open() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    dataSource = LIBRARY.openDataSource("test", Map.of("label", "java-read"));
  }

  @AfterAll
  static void close() {
    dataSource.close();
    ALLOCATOR.close();
  }

  /** Plans a complete read of the table and returns its remote execution. */
  private static RemoteExecution plan(Session session, String... table) {
    PushdownResult result = session.planPushdown(OfferedPlans.read(table));
    return ((PushdownResult.Planned) result).remoteExecution();
  }

  /**
   * A read started into an {@code ArrowArrayStream}, and an Arrow reader of the stream. A null
   * timeout starts the read without one.
   */
  private static final class Read implements AutoCloseable {
    final Operation operation;
    final ArrowReader reader;

    Read(Session session, RemoteExecution remoteExecution, Duration timeout) {
      try (ArrowArrayStream stream = ArrowArrayStream.allocateNew(ALLOCATOR)) {
        operation =
            timeout == null
                ? session.startRead(remoteExecution, stream.memoryAddress())
                : session.startRead(remoteExecution, timeout, stream.memoryAddress());
        // Moves the stream into the reader and leaves the structure released.
        reader = Data.importArrayStream(ALLOCATOR, stream);
      }
    }

    /** Pulls the next batch and returns its values, or null at the end of the stream. */
    List<Long> next() throws IOException {
      if (!reader.loadNextBatch()) {
        return null;
      }
      BigIntVector values = (BigIntVector) reader.getVectorSchemaRoot().getVector("value");
      List<Long> batch = new ArrayList<>();
      for (int i = 0; i < values.getValueCount(); i++) {
        batch.add(values.get(i));
      }
      return batch;
    }

    /** Pulls every batch. */
    List<List<Long>> all() throws IOException {
      List<List<Long>> batches = new ArrayList<>();
      for (List<Long> batch = next(); batch != null; batch = next()) {
        batches.add(batch);
      }
      return batches;
    }

    /** Asserts that the next pull fails, and returns the operation's error. */
    ConnectorException failure() {
      IOException pulled = assertThrows(IOException.class, this::next);
      ConnectorException error = operation.error().orElseThrow();
      assertTrue(
          pulled.getMessage().contains(error.getMessage()),
          pulled.getMessage() + " carries " + error.getMessage());
      return error;
    }

    /** Releases the stream, then closes the operation. */
    @Override
    public void close() throws IOException {
      reader.close();
      operation.close();
    }
  }

  @Test
  void batchesAreReadToTheEnd() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "3");
        Read read = new Read(session, remoteExecution, LONG)) {
      // The schema is known before anything is sent.
      assertEquals(
          MinorType.BIGINT,
          read.reader.getVectorSchemaRoot().getVector("value").getMinorType());
      assertFalse(read.reader.getVectorSchemaRoot().getSchema().getFields().get(0).isNullable());
      assertEquals(List.of(List.of(0L), List.of(1L), List.of(2L)), read.all());
      assertFalse(read.operation.error().isPresent());
      assertEquals("Operation{open}", read.operation.toString());
    }
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "rows", "5");
        Read read = new Read(session, remoteExecution, LONG)) {
      assertEquals(List.of(List.of(0L, 1L, 2L, 3L, 4L)), read.all());
    }
  }

  @Test
  void anEmptyResultEndsWithoutBatches() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "0");
        Read read = new Read(session, remoteExecution, LONG)) {
      assertNull(read.next());
      assertNull(read.next());
      assertFalse(read.operation.error().isPresent());
    }
  }

  @Test
  void aRemoteExecutionIsReadOnSeveralSessionsAndAfterARestore() throws Exception {
    try (Session planning = dataSource.openSession();
        RemoteExecution remoteExecution = plan(planning, "batches", "2");
        Session reading = dataSource.openSession()) {
      try (Read read = new Read(reading, remoteExecution, LONG)) {
        assertEquals(List.of(List.of(0L), List.of(1L)), read.all());
      }
      try (DataSource other = LIBRARY.openDataSource("test", Map.of("label", "java-restored"));
          Session session = other.openSession();
          RemoteExecution restored = session.restoreRemoteExecution(remoteExecution.encode());
          Read read = new Read(session, restored, LONG)) {
        assertEquals(List.of(List.of(0L), List.of(1L)), read.all());
      }
    }
  }

  @Test
  void aFailedFirstPullLeavesTheStructuredErrorOnTheOperation() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "test", "fail");
        Read read = new Read(session, remoteExecution, LONG)) {
      ConnectorException error = read.failure();
      assertEquals(ErrorKind.DATA_SOURCE, error.kind());
      assertTrue(error.isRetryable());
      assertEquals("the test source failed", error.getMessage());
      assertEquals("40001", error.dataSourceCode().orElseThrow());
      assertEquals("could not serialize\0access", error.dataSourceMessage().orElseThrow());
      assertFalse(error.toString().contains("could not serialize"));
      // Asked again, the same error.
      assertEquals("40001", read.operation.error().orElseThrow().dataSourceCode().orElseThrow());
    }
  }

  @Test
  void aReadFailsAfterSomeBatches() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "fail-after", "2");
        Read read = new Read(session, remoteExecution, LONG)) {
      assertEquals(List.of(0L), read.next());
      assertEquals(List.of(1L), read.next());
      assertFalse(read.operation.error().isPresent());
      assertEquals(ErrorKind.DATA_SOURCE, read.failure().kind());
    }
  }

  @Test
  void aReadThatExceedsItsTimeoutIsStopped() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "test", "block");
        Read read = new Read(session, remoteExecution, Duration.ofMillis(50))) {
      ConnectorException error = read.failure();
      assertEquals(ErrorKind.TIMEOUT, error.kind());
    }
  }

  @Test
  void aReadWithoutATimeoutIsReadToTheEnd() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "3");
        Read read = new Read(session, remoteExecution, null)) {
      assertEquals(List.of(List.of(0L), List.of(1L), List.of(2L)), read.all());
      assertFalse(read.operation.error().isPresent());
    }
  }

  @Test
  void aReadWithoutATimeoutRunsUntilItIsCancelled() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "test", "block");
        Read read = new Read(session, remoteExecution, null)) {
      Background<List<Long>> pull = new Background<>(read::next);
      pull.awaitNative(PULL);
      // Longer than the timeout that stops the same read in aReadThatExceedsItsTimeoutIsStopped.
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(500));
      pull.awaitNative(PULL);
      read.operation.cancel();
      assertThrows(IOException.class, pull::result);
      assertEquals(ErrorKind.CANCELLATION, read.operation.error().orElseThrow().kind());
    }
  }

  @Test
  void theTimeoutCountsFromTheFirstPull() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "1");
        Read read = new Read(session, remoteExecution, Duration.ofSeconds(1))) {
      // Longer than the timeout, which has not started.
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1500));
      assertEquals(List.of(List.of(0L)), read.all());
    }
  }

  @Test
  void aReadCancelledBeforeItsFirstPullFailsThatPull() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "2");
        Read read = new Read(session, remoteExecution, LONG)) {
      read.operation.cancel();
      read.operation.cancel();
      assertEquals(ErrorKind.CANCELLATION, read.failure().kind());
    }
  }

  @Test
  void aPullWaitingForTheSourceIsCancelledFromAnotherThread() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "test", "block");
        Read read = new Read(session, remoteExecution, LONG)) {
      Background<List<Long>> pull = new Background<>(read::next);
      pull.awaitNative(PULL);
      read.operation.cancel();
      assertThrows(IOException.class, pull::result);
      assertEquals(ErrorKind.CANCELLATION, read.operation.error().orElseThrow().kind());
    }
  }

  @Test
  void aReadCancelledBetweenBatchesFailsItsNextPull() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "3");
        Read read = new Read(session, remoteExecution, LONG)) {
      assertEquals(List.of(0L), read.next());
      read.operation.cancel();
      assertEquals(ErrorKind.CANCELLATION, read.failure().kind());
    }
  }

  @Test
  void aStreamReleasedEarlyFreesTheSession() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "3")) {
      Read read = new Read(session, remoteExecution, LONG);
      // Another request while the stream is open is refused, and the read keeps running.
      assertBusy(session, remoteExecution);
      assertEquals(List.of(0L), read.next());
      read.close();
      // Released without being pulled at all.
      new Read(session, remoteExecution, LONG).close();
      try (Read next = new Read(session, remoteExecution, LONG)) {
        assertEquals(3, next.all().size());
      }
      // A stream pulled to its end frees the session too, before it is released.
      try (Read next = new Read(session, remoteExecution, LONG)) {
        next.all();
        plan(session, "batches", "1").close();
      }
    }
  }

  /** Asserts that the session refuses a request while a read holds it. */
  private static void assertBusy(Session session, RemoteExecution remoteExecution) {
    ConnectorException error =
        assertThrows(
            ConnectorException.class,
            () -> session.planPushdown(OfferedPlans.read("batches", "1")));
    assertEquals(ErrorKind.INVALID_STATE, error.kind());
    try (ArrowArrayStream stream = ArrowArrayStream.allocateNew(ALLOCATOR)) {
      error =
          assertThrows(
              ConnectorException.class,
              () -> session.startRead(remoteExecution, LONG, stream.memoryAddress()));
      assertEquals(ErrorKind.INVALID_STATE, error.kind());
      // A read that did not start leaves the structure released, with nothing to release.
      assertEquals(0, stream.snapshot().release);
    }
  }

  @Test
  void aStructureHoldingALiveStreamIsNotOverwritten() throws Exception {
    try (Session first = dataSource.openSession();
        Session second = dataSource.openSession();
        RemoteExecution remoteExecution = plan(first, "batches", "2");
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(ALLOCATOR)) {
      Operation operation = first.startRead(remoteExecution, LONG, stream.memoryAddress());
      long release = stream.snapshot().release;
      assertTrue(release != 0);
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> second.startRead(remoteExecution, LONG, stream.memoryAddress()));
      assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
      assertEquals(release, stream.snapshot().release);
      // The first read's stream is intact.
      try (ArrowReader reader = Data.importArrayStream(ALLOCATOR, stream)) {
        int batches = 0;
        while (reader.loadNextBatch()) {
          batches++;
        }
        assertEquals(2, batches);
      }
      operation.close();
    }
  }

  @Test
  void invalidArgumentsAreRefusedInJava() {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "1");
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(ALLOCATOR)) {
      long address = stream.memoryAddress();
      assertThrows(
          IllegalArgumentException.class, () -> session.startRead(remoteExecution, LONG, 0));
      assertThrows(
          IllegalArgumentException.class,
          () -> session.startRead(remoteExecution, Duration.ZERO, address));
      assertThrows(
          IllegalArgumentException.class,
          () -> session.startRead(remoteExecution, Duration.ofMillis(-1), address));
      assertThrows(NullPointerException.class, () -> session.startRead(null, LONG, address));
      assertThrows(
          NullPointerException.class, () -> session.startRead(remoteExecution, null, address));
      assertThrows(IllegalArgumentException.class, () -> session.startRead(remoteExecution, 0));
      assertThrows(NullPointerException.class, () -> session.startRead(null, address));
      // A misaligned address is refused before anything is written.
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> session.startRead(remoteExecution, LONG, address + 1));
      assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
      assertEquals(0, stream.snapshot().release);
    }
  }

  @Test
  void aClosedOperationFailsItsStreamsNextPull() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "batches", "3")) {
      Read read = new Read(session, remoteExecution, LONG);
      assertEquals(List.of(0L), read.next());
      read.operation.close();
      read.operation.close();
      assertEquals("Operation{closed}", read.operation.toString());
      assertThrows(IOException.class, read::next);
      assertThrows(IllegalStateException.class, read.operation::error);
      // Cancelling a closed operation does nothing.
      read.operation.cancel();
      read.reader.close();
      // The session is free again.
      try (Read next = new Read(session, remoteExecution, LONG)) {
        assertEquals(3, next.all().size());
      }
    }
  }

  @Test
  void closingAnOperationStopsAPullOnAnotherThread() throws Exception {
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution = plan(session, "test", "block")) {
      Read read = new Read(session, remoteExecution, LONG);
      Background<List<Long>> pull = new Background<>(read::next);
      pull.awaitNative(PULL);
      assertTimeoutPreemptively(Duration.ofSeconds(Background.WAIT_SECONDS), read.operation::close);
      assertThrows(IOException.class, pull::result);
      read.reader.close();
    }
  }

  @Test
  void aStreamOutlivesItsSessionAndDataSource() throws Exception {
    DataSource other = LIBRARY.openDataSource("test", Map.of("label", "java-orphan"));
    try {
      Session session = other.openSession();
      RemoteExecution remoteExecution = plan(session, "batches", "3");
      Read read = new Read(session, remoteExecution, LONG);
      assertEquals(List.of(0L), read.next());
      session.close();
      remoteExecution.close();
      ConnectorException error = read.failure();
      assertEquals(ErrorKind.INVALID_STATE, error.kind());
      read.close();

      Session second = other.openSession();
      try (RemoteExecution again = plan(second, "batches", "3")) {
        Read orphan = new Read(second, again, LONG);
        other.close();
        assertEquals(ErrorKind.INVALID_STATE, orphan.failure().kind());
        orphan.close();
      }
      second.close();
    } finally {
      other.close();
    }
  }

  @Test
  void aPullBlockedWhenItsSessionClosesEndsAtItsTimeout() throws Exception {
    Session session = dataSource.openSession();
    RemoteExecution remoteExecution = plan(session, "test", "block");
    // Long enough for the test to see the pull blocked before the timeout ends it.
    Read read = new Read(session, remoteExecution, Duration.ofSeconds(2));
    Background<List<Long>> pull = new Background<>(read::next);
    pull.awaitNative(PULL);
    session.close();
    // The library refuses to cancel an operation of a closed session, so the close waits for the
    // pull, which the timeout ends.
    assertThrows(ConnectorException.class, read.operation::cancel);
    assertTimeoutPreemptively(Duration.ofSeconds(Background.WAIT_SECONDS), read.operation::close);
    assertThrows(IOException.class, pull::result);
    read.reader.close();
    remoteExecution.close();
  }

  @Test
  void readsOnSeveralSessionsRunConcurrently() throws Exception {
    List<Background<Long>> readers = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      readers.add(
          new Background<>(
              () -> {
                try (Session session = dataSource.openSession();
                    RemoteExecution remoteExecution = plan(session, "batches", "50");
                    Read read = new Read(session, remoteExecution, LONG)) {
                  long sum = 0;
                  for (List<Long> batch : read.all()) {
                    sum += batch.get(0);
                  }
                  return sum;
                }
              }));
    }
    for (Background<Long> reader : readers) {
      assertEquals(49 * 50 / 2, reader.result());
    }
  }

  @Test
  void cancelsRacingACloseNeverReachAClosedOperation() throws Exception {
    for (int round = 0; round < 20; round++) {
      try (Session session = dataSource.openSession();
          RemoteExecution remoteExecution = plan(session, "test", "block")) {
        Read read = new Read(session, remoteExecution, LONG);
        Background<List<Long>> pull = new Background<>(read::next);
        Background<Void> cancels =
            new Background<>(
                () -> {
                  for (int i = 0; i < 100; i++) {
                    read.operation.cancel();
                  }
                  return null;
                });
        read.operation.close();
        cancels.result();
        assertThrows(IOException.class, pull::result);
        read.reader.close();
      }
    }
  }
}
