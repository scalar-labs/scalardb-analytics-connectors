package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Metadata results that break the C header's rules, from a connector library built to return them
 * ({@code crates/connector-api-jni/examples/misbehaving_connector_api.rs}), in a JVM of its own.
 * Each throws {@link ConnectorException} of kind {@link ErrorKind#INTERNAL}, and the JNI library
 * frees the result once: that library fails a request made while a result is not freed, and ends
 * the process on any other free.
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
}
