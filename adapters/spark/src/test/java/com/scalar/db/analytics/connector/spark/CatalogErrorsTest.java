package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.ErrorKind;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Errors of the connector library reach Spark as {@link SparkConnectorException}s that say what the
 * catalog was doing and the error's kind, with the library's error as the cause. The test
 * Connector's catalog fails a request naming {@code fail}, blocks one naming {@code block} until it
 * times out, and panics in one naming {@code panic}.
 */
class CatalogErrorsTest {
  @TempDir static Path directory;

  private static LocalSpark spark;
  private static SparkConnectorCatalog catalog;

  @BeforeAll
  static void start() {
    spark = LocalSpark.start(directory, Map.of());
    catalog =
        TestCatalogs.open("cat", TestCatalogs.options("spark-errors", "metadataTimeout", "1s"));
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  private static ConnectorException assertFails(String message, Executable request) {
    SparkConnectorException error = assertThrows(SparkConnectorException.class, request);
    assertEquals(message, error.getMessage());
    ConnectorException cause = assertInstanceOf(ConnectorException.class, error.getCause());
    // The Data Source's message may hold user data, and stays in the cause, apart.
    cause.dataSourceMessage().ifPresent(text -> assertFalse(error.getMessage().contains(text)));
    return cause;
  }

  @Test
  void aFailedRequestSaysWhatFailedWithItsKind() {
    ConnectorException cause =
        assertFails(
            "ScalarDB Analytics could not read the table metadata of test.public.fail in catalog"
                + " cat: data source: the test source failed (Data Source code 40001)",
            () -> catalog.loadTable(Identifier.of(new String[] {"test", "public"}, "fail")));
    assertEquals(ErrorKind.DATA_SOURCE, cause.kind());
    assertTrue(cause.isRetryable());
    assertEquals(Optional.of("could not serialize\0access"), cause.dataSourceMessage());

    assertEquals(
        ErrorKind.DATA_SOURCE,
        assertFails(
                "ScalarDB Analytics could not list the tables of namespace test.fail in catalog"
                    + " cat: data source: the test source failed (Data Source code 40001)",
                () -> catalog.listTables(new String[] {"test", "fail"}))
            .kind());
  }

  @Test
  void aRequestThatExceedsTheMetadataTimeoutFailsWithTimeout() {
    long started = System.nanoTime();
    SparkConnectorException error =
        assertThrows(
            SparkConnectorException.class,
            () -> catalog.loadTable(Identifier.of(new String[] {"test"}, "block")));
    Duration elapsed = Duration.ofNanos(System.nanoTime() - started);
    assertEquals(ErrorKind.TIMEOUT, ((ConnectorException) error.getCause()).kind());
    assertTrue(elapsed.compareTo(Duration.ofSeconds(1)) >= 0, elapsed.toString());
    assertTrue(elapsed.compareTo(Duration.ofSeconds(20)) < 0, elapsed.toString());
  }

  @Test
  void aPanicInTheConnectorIsInternal() {
    SparkConnectorException error =
        assertThrows(
            SparkConnectorException.class,
            () -> catalog.loadTable(Identifier.of(new String[] {"test"}, "panic")));
    assertEquals(
        ErrorKind.INTERNAL, ((ConnectorException) error.getCause()).kind(), error.getMessage());
  }

  /** A session whose request failed is closed, and the catalog goes on with another. */
  @Test
  void theCatalogWorksAfterFailures() throws Exception {
    for (String name : new String[] {"fail", "panic", "fail"}) {
      assertThrows(
          SparkConnectorException.class,
          () -> catalog.loadTable(Identifier.of(new String[] {"test"}, name)));
      assertArrayEquals(
          new String[][] {{"test"}}, catalog.listNamespaces(), "after " + name);
    }
  }

  @Test
  void aDataSourceThatCannotBeOpenedFailsInitialization() {
    ConnectorException unknownConnector =
        assertFails(
            "ScalarDB Analytics could not open the Data Source of catalog bad with Connector"
                + " nope: invalid settings: Connector `nope` is not built into this library",
            () -> TestCatalogs.open("bad", TestCatalogs.options("x", "connector", "nope")));
    assertEquals(ErrorKind.INVALID_SETTINGS, unknownConnector.kind());

    SparkConnectorException unknownOption =
        assertThrows(
            SparkConnectorException.class,
            () -> TestCatalogs.open("bad", TestCatalogs.options("x", "option.colour", "red")));
    assertEquals(
        ErrorKind.INVALID_SETTINGS, ((ConnectorException) unknownOption.getCause()).kind());
    assertTrue(unknownOption.getMessage().contains("colour"), unknownOption.getMessage());

    // The test Connector fails to open with label fail-open, with a Data Source error.
    SparkConnectorException failedOpen =
        assertThrows(
            SparkConnectorException.class,
            () -> TestCatalogs.open("bad", TestCatalogs.options("fail-open")));
    assertEquals(ErrorKind.DATA_SOURCE, ((ConnectorException) failedOpen.getCause()).kind());
  }

  @Test
  void anInvalidOptionFailsInitializationNamingItsKey() {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () -> TestCatalogs.open("bad", TestCatalogs.options("x", "metadataTimeout", "never")));
    assertTrue(
        error.getMessage().startsWith("spark.sql.catalog.bad.metadataTimeout must be"),
        error.getMessage());
  }

  @Test
  void everyKindIsNamedAsTheContractNamesIt() {
    Map<ErrorKind, String> names = new EnumMap<>(ErrorKind.class);
    for (ErrorKind kind : ErrorKind.values()) {
      names.put(kind, SparkConnectorException.kind(kind));
    }
    assertEquals(
        Map.ofEntries(
            Map.entry(ErrorKind.INVALID_SETTINGS, "invalid settings"),
            Map.entry(ErrorKind.CONNECTION, "connection"),
            Map.entry(ErrorKind.AUTHENTICATION, "authentication"),
            Map.entry(ErrorKind.PERMISSION_DENIED, "permission denied"),
            Map.entry(ErrorKind.INVALID_REQUEST, "invalid request"),
            Map.entry(ErrorKind.INVALID_STATE, "invalid state"),
            Map.entry(ErrorKind.DOES_NOT_EXIST, "does not exist"),
            Map.entry(ErrorKind.SCHEMA_MISMATCH, "schema mismatch"),
            Map.entry(ErrorKind.NOT_FOUND, "not found"),
            Map.entry(ErrorKind.DATA, "data"),
            Map.entry(ErrorKind.CANCELLATION, "cancellation"),
            Map.entry(ErrorKind.TIMEOUT, "timeout"),
            Map.entry(ErrorKind.RESOURCE, "resource"),
            Map.entry(ErrorKind.DATA_SOURCE, "data source"),
            Map.entry(ErrorKind.INTERNAL, "internal")),
        names);
  }
}
