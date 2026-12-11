package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Metadata results, pushdown results, and reads that break the C header's rules, from a connector
 * library built to return them ({@code
 * crates/connector-api-jni/examples/misbehaving_connector_api.rs}), in a JVM of its own. Each
 * throws {@link ConnectorException} of kind {@link ErrorKind#INTERNAL}, and the JNI library frees
 * the result once: that library fails a request made while a result, a read's stream, or encoded
 * bytes are not freed, and ends the process on any other free. It also ends the process when a
 * remote execution or an operation that is not open is closed, and counts the open ones.
 */
class MisbehavingLibraryTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.misbehavingLibrary")));
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  private static DataSource dataSource;
  private static Session session;

  @BeforeAll
  static void open() {
    dataSource = LIBRARY.openDataSource("misbehaving", Map.of());
    session = dataSource.openSession();
  }

  @AfterAll
  static void close() {
    session.close();
    dataSource.close();
  }

  private static List<NamespaceEntry> listNamespaces(String name) {
    return session.listNamespaces(NameFilter.of(name), TIMEOUT);
  }

  private static TableMetadataResult readTableMetadata(String name) {
    return session.readTableMetadata(List.of(List.of(name, "orders")), TIMEOUT);
  }

  /** Asserts that a request throws, and that its result was freed. */
  private static void assertFails(ErrorKind kind, String message, Executable request) {
    ConnectorException error = assertThrows(ConnectorException.class, request);
    assertEquals(kind, error.kind());
    assertEquals(message, error.getMessage());
    assertEquals(List.of(new NamespaceEntry.Item(List.of("good"))), listNamespaces("good"));
  }

  private static void assertRejected(String output, Executable request) {
    assertFails(ErrorKind.INTERNAL, "the connector library returned " + output, request);
  }

  @Test
  void malformedListsAreRejected() {
    assertRejected("an unknown list entry state 9", () -> listNamespaces("unknown-state"));
    // Entries already converted are dropped with the result.
    assertRejected("an unknown list entry state 9", () -> listNamespaces("late-unknown-state"));
    assertRejected("no namespace entries", () -> listNamespaces("no-entries"));
    assertRejected("no unreadable reason", () -> listNamespaces("no-reason"));
    assertRejected("no namespace list", () -> listNamespaces("no-result"));
    // Java checks the values that select an enumeration constant.
    assertRejected(
        "an unknown table kind 99",
        () -> session.listTables(NameFilter.all(), NameFilter.all(), TIMEOUT));
  }

  @Test
  void anErrorReturnedWithAResultIsThrownAndTheResultFreed() {
    assertFails(
        ErrorKind.DATA_SOURCE,
        "the misbehaving source failed",
        () -> listNamespaces("error-and-result"));
  }

  @Test
  void malformedTableMetadataIsRejected() {
    assertRejected(
        "an unknown table record state 99", () -> readTableMetadata("unknown-record-state"));
    assertRejected(
        "a read table record without its metadata", () -> readTableMetadata("no-metadata"));
    assertRejected("an unknown column type state 7", () -> readTableMetadata("unknown-type-state"));
    assertRejected("an unknown column nullability 2", () -> readTableMetadata("bad-truth"));
    assertRejected(
        "an unknown constraint kind 9", () -> readTableMetadata("unknown-constraint-kind"));
    assertRejected("no array element type", () -> readTableMetadata("no-element-type"));
    assertRejected(
        "an unknown Analytics type kind 99", () -> readTableMetadata("unknown-type-kind"));
  }

  @Test
  void typesNestedDeeperThan64LevelsAreRefused() {
    TableMetadataResult result = readTableMetadata("depth-64");
    TableRecord.Read record = (TableRecord.Read) result.records().get(0);
    AnalyticsType analyticsType =
        ((ColumnType.Mapped) record.tableMetadata().columns().get(0).type()).analyticsType();
    int depth = 1;
    while (analyticsType instanceof AnalyticsType.ArrayType) {
      analyticsType = ((AnalyticsType.ArrayType) analyticsType).elementType();
      depth++;
    }
    assertEquals(AnalyticsType.INT, analyticsType);
    assertEquals(64, depth);

    String tooDeep =
        "an Analytics type nested deeper than 64 levels, which the Java binding does not convert";
    assertRejected(tooDeep, () -> readTableMetadata("depth-65"));
    // A cycle, which the header rules out, ends at the same limit instead of the stack's.
    assertRejected(tooDeep, () -> readTableMetadata("cyclic-type"));
  }

  private static PushdownResult plan(String text) {
    return session.planPushdown(text.getBytes(StandardCharsets.UTF_8));
  }

  /** Returns how many remote executions and operations the library holds open. */
  private static int openHandles() {
    NamespaceEntry.Item entry = (NamespaceEntry.Item) listNamespaces("handles").get(0);
    return Integer.parseInt(entry.namespace().get(0));
  }

  @Test
  void malformedPushdownResultsAreRejected() {
    assertRejected("no pushdown result", () -> plan("no-result"));
    assertRejected("a planned pushdown without a remote plan", () -> plan("no-remote-plan"));
    assertRejected("absent bytes with a length", () -> plan("bad-bytes"));
    assertRejected(
        "no remote execution of a planned pushdown", () -> plan("no-remote-execution"));
    assertRejected("an unsupported pushdown without a reason", () -> plan("unsupported-no-reason"));
    assertFails(
        ErrorKind.DATA_SOURCE, "the misbehaving source failed", () -> plan("error-and-result"));
    assertFails(
        ErrorKind.RESOURCE,
        "the misbehaving connector has no remote execution",
        () -> plan("remote-execution-error"));
    assertRejected("an unknown error kind 99", () -> plan("error-kind-99"));
    assertEquals(0, openHandles());
  }

  @Test
  void wellFormedPushdownResultsAreConverted() {
    PushdownResult.Planned planned = (PushdownResult.Planned) plan("planned");
    assertArrayEquals("remote".getBytes(StandardCharsets.UTF_8), planned.remotePlan());
    assertFalse(planned.localPlan().isPresent());
    PushdownResult.Planned partial = (PushdownResult.Planned) plan("planned-local");
    assertArrayEquals(
        "local".getBytes(StandardCharsets.UTF_8), partial.localPlan().orElseThrow());
    assertEquals(2, openHandles());
    planned.remoteExecution().close();
    partial.remoteExecution().close();
    assertEquals(0, openHandles());
    assertEquals(
        "the misbehaving connector cannot plan this",
        ((PushdownResult.Unsupported) plan("unsupported")).reason());
  }

  private static RemoteExecution restore(String name) {
    return session.restoreRemoteExecution(name.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void encodedBytesAreFreedOnce() {
    try (RemoteExecution remoteExecution = restore("good")) {
      assertArrayEquals("good".getBytes(StandardCharsets.UTF_8), remoteExecution.encode());
      assertArrayEquals("good".getBytes(StandardCharsets.UTF_8), remoteExecution.encode());
    }
    try (RemoteExecution remoteExecution = restore("encode-null")) {
      assertRejected("no encoded remote execution", remoteExecution::encode);
    }
    try (RemoteExecution remoteExecution = restore("encode-error")) {
      assertFails(
          ErrorKind.RESOURCE, "the misbehaving connector cannot encode", remoteExecution::encode);
    }
    assertEquals(0, openHandles());
  }

  @Test
  void aReadThatCannotBeHandedOverLeavesNothingBehind() {
    try (BufferAllocator allocator = new RootAllocator();
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
      long address = stream.memoryAddress();
      for (String name : List.of("read-no-operation", "read-no-stream")) {
        try (RemoteExecution remoteExecution = restore(name)) {
          assertRejected(
              name.equals("read-no-operation") ? "a read without an operation" : "a read without a stream",
              () -> session.startRead(remoteExecution, TIMEOUT, address));
          // Whatever the library wrote is released, and its operation closed.
          assertEquals(0, stream.snapshot().release);
          assertEquals(1, openHandles());
        }
      }
      try (RemoteExecution remoteExecution = restore("read-error-and-stream")) {
        assertFails(
            ErrorKind.DATA_SOURCE,
            "the misbehaving read failed",
            () -> session.startRead(remoteExecution, TIMEOUT, address));
        assertEquals(0, stream.snapshot().release);
      }
      assertEquals(0, openHandles());
    }
  }

  @Test
  void anOperationErrorOfAnUnknownKindIsRejected() {
    try (BufferAllocator allocator = new RootAllocator();
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator);
        RemoteExecution remoteExecution = restore("bad-error-kind")) {
      Operation operation = session.startRead(remoteExecution, TIMEOUT, stream.memoryAddress());
      try {
        ConnectorException error = operation.error().orElseThrow();
        assertEquals(ErrorKind.INTERNAL, error.kind());
        assertEquals(
            "the connector library returned an unknown error kind 99", error.getMessage());
      } finally {
        // Released however the test ends, so that the other tests' requests are not refused.
        NativeMethods.streamRelease(stream.memoryAddress());
        operation.close();
      }
      assertEquals(0, stream.snapshot().release);
      // Releasing a released stream does nothing.
      NativeMethods.streamRelease(stream.memoryAddress());
      // Only the remote execution is open.
      assertEquals(1, openHandles());
    }
    assertEquals(0, openHandles());
  }
}
