package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Paths;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Data Sources after the library shuts down, in a JVM of its own. */
class LibraryShutdownTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  @Test
  void theCApiAnswersCallsAfterShutdownWithInvalidState() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    DataSource dataSource = LIBRARY.openDataSource("test", Map.of("label", "java-shutdown"));
    Session session = dataSource.openSession();
    LIBRARY.shutdown();

    // Java still holds open handles, so the calls reach the C API, which refuses them.
    assertInvalidState("the library was shut down", dataSource::openSession);
    assertInvalidState(
        "the library is not initialized",
        () -> LIBRARY.openDataSource("test", Map.of("label", "java-shutdown")));

    // A Data Source belongs to the library it was opened in, not to a later initialization.
    LIBRARY.initialize(LibrarySettings.builder().build());
    assertInvalidState("the library was shut down", dataSource::openSession);
    LIBRARY.openDataSource("test", Map.of("label", "java-shutdown")).close();

    // Handles of a shut-down library still close.
    session.close();
    dataSource.close();
    LIBRARY.shutdown();
  }

  private static void assertInvalidState(String message, Runnable call) {
    ConnectorException error = assertThrows(ConnectorException.class, call::run);
    assertEquals(ErrorKind.INVALID_STATE, error.kind());
    assertEquals(message, error.getMessage());
  }
}
