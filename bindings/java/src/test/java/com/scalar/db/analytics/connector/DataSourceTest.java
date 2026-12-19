package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Opening and closing Data Sources and sessions of the test Connector, in a JVM of its own. */
class DataSourceTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  @BeforeAll
  static void initialize() {
    LIBRARY.initialize(LibrarySettings.builder().build());
  }

  private static Map<String, String> label(String label) {
    Map<String, String> options = new HashMap<>();
    options.put("label", "java-" + label);
    return options;
  }

  @Test
  void sessionsAreOpenedAndClosedBeforeTheirDataSource() {
    try (DataSource dataSource = LIBRARY.openDataSource("test", label("order"))) {
      assertEquals("test", dataSource.connector());
      assertEquals("DataSource{connector=test}", dataSource.toString());
      try (Session first = dataSource.openSession();
          Session second = dataSource.openSession()) {
        assertEquals("Session{connector=test}", first.toString());
        assertEquals("Session{connector=test}", second.toString());
      }
      // Sessions can be opened again after others closed.
      dataSource.openSession().close();
    }
  }

  @Test
  void everyOptionFormIsAccepted() {
    Map<String, String> options = new LinkedHashMap<>(label("forms"));
    options.put("token", "t");
    options.put("attempts", "3");
    options.put("verbose", "true");
    LIBRARY.openDataSource("test", options, Duration.ofSeconds(5)).close();
  }

  @Test
  void aSecondCloseDoesNothingAndCallsAfterTheCloseThrow() {
    DataSource dataSource = LIBRARY.openDataSource("test", label("closed"));
    Session session = dataSource.openSession();
    session.close();
    session.close();
    assertEquals("Session{connector=test, closed}", session.toString());

    dataSource.close();
    dataSource.close();
    assertEquals("DataSource{connector=test, closed}", dataSource.toString());
    IllegalStateException error =
        assertThrows(IllegalStateException.class, dataSource::openSession);
    assertEquals("the data source is closed", error.getMessage());
  }

  @Test
  void aSessionOutlivingItsDataSourceIsStillSafeToClose() {
    // The wrong order is the caller's mistake, which the C API keeps safe.
    DataSource dataSource = LIBRARY.openDataSource("test", label("parent-first"));
    Session session = dataSource.openSession();
    dataSource.close();
    session.close();
    session.close();
  }

  @Test
  void aDataSourceErrorKeepsItsSourceDetailsApart() {
    ConnectorException error =
        assertThrows(
            ConnectorException.class,
            () -> LIBRARY.openDataSource("test", Map.of("label", "fail-open")));
    assertEquals(ErrorKind.DATA_SOURCE, error.kind());
    assertTrue(error.isRetryable());
    assertEquals("the test source failed", error.getMessage());
    assertEquals(Optional.of("40001"), error.dataSourceCode());
    // The text crosses with its length, so an embedded U+0000 survives.
    assertEquals(Optional.of("could not serialize\0access"), error.dataSourceMessage());
    assertEquals(
        "com.scalar.db.analytics.connector.ConnectorException (DATA_SOURCE, retryable):"
            + " the test source failed",
        error.toString());
  }

  @Test
  void invalidSettingsNameTheConnectorOrTheOption() {
    assertInvalidSettings(
        "Connector `nope` is not built into this library", "nope", label("unknown"));
    assertInvalidSettings("option `label` is required", "test", Map.of());
    assertInvalidSettings(
        "option `password` is not accepted", "test", with(label("unknown-option"), "password", "x"));
    assertInvalidSettings(
        "option `verbose` must be `true` or `false`",
        "test",
        with(label("boolean"), "verbose", "yes"));
  }

  @Test
  void textTheCApiCannotReceiveIsAnInvalidRequest() {
    assertInvalidRequest("the Connector name contains U+0000", "te\0st", label("nul"));
    assertInvalidRequest(
        "an option key contains U+0000", "test", with(label("nul-key"), "la\0bel", "x"));
    assertInvalidRequest(
        "the value of option `label` contains U+0000", "test", Map.of("label", "a\0b"));
    assertInvalidRequest(
        "the value of option `label` is not Unicode text", "test", Map.of("label", "a\uD800"));
  }

  @Test
  void invalidArgumentsAreRefusedInJava() {
    assertThrows(NullPointerException.class, () -> LIBRARY.openDataSource(null, Map.of()));
    assertThrows(NullPointerException.class, () -> LIBRARY.openDataSource("test", null));
    NullPointerException error =
        assertThrows(
            NullPointerException.class,
            () -> LIBRARY.openDataSource("test", with(label("null"), "token", null)));
    assertEquals("the value of option `token` is null", error.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> LIBRARY.openDataSource("test", label("zero"), Duration.ZERO));
    assertThrows(
        IllegalArgumentException.class,
        () -> LIBRARY.openDataSource("test", label("negative"), Duration.ofMillis(-1)));
    assertThrows(
        NullPointerException.class, () -> LIBRARY.openDataSource("test", label("null"), null));
  }

  @Test
  void connectionTimeoutsRoundUpToWholeMilliseconds() {
    assertEquals(1, ConnectorLibrary.milliseconds(Duration.ofNanos(1)));
    assertEquals(1000, ConnectorLibrary.milliseconds(Duration.ofSeconds(1)));
    assertEquals(1001, ConnectorLibrary.milliseconds(Duration.ofSeconds(1).plusNanos(1)));
    assertEquals(Long.MAX_VALUE, ConnectorLibrary.milliseconds(Duration.ofSeconds(Long.MAX_VALUE)));
    LIBRARY.openDataSource("test", label("tiny"), Duration.ofNanos(1)).close();
    LIBRARY.openDataSource("test", label("huge"), Duration.ofSeconds(Long.MAX_VALUE)).close();
  }

  private static Map<String, String> with(Map<String, String> options, String key, String value) {
    Map<String, String> copy = new HashMap<>(options);
    copy.put(key, value);
    return copy;
  }

  private static void assertInvalidSettings(
      String message, String connector, Map<String, String> options) {
    ConnectorException error =
        assertThrows(ConnectorException.class, () -> LIBRARY.openDataSource(connector, options));
    assertEquals(ErrorKind.INVALID_SETTINGS, error.kind());
    assertFalse(error.isRetryable());
    assertEquals(message, error.getMessage());
    assertEquals(Optional.empty(), error.dataSourceCode());
    assertEquals(Optional.empty(), error.dataSourceMessage());
  }

  private static void assertInvalidRequest(
      String message, String connector, Map<String, String> options) {
    ConnectorException error =
        assertThrows(ConnectorException.class, () -> LIBRARY.openDataSource(connector, options));
    assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
    assertEquals(message, error.getMessage());
  }
}
