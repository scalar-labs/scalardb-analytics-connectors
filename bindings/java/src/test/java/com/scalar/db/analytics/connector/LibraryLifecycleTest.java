package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Initialization and shutdown of the process-wide library, in a JVM of its own. */
class LibraryLifecycleTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  @Test
  void theOwnerInitializesTheLibraryOnceAndShutsItDown(@TempDir Path directory) {
    LibrarySettings settings =
        LibrarySettings.builder()
            .adbcDriverDirectory(directory.resolve("adbc"))
            .odbcDriverDirectory(directory.resolve("odbc"))
            .build();
    assertFalse(LIBRARY.isInitialized());
    LIBRARY.initialize(settings);
    assertTrue(LIBRARY.isInitialized());

    // A second initialization is not counted, so that only the owner shuts down.
    ConnectorException error =
        assertThrows(ConnectorException.class, () -> LIBRARY.initialize(settings));
    assertEquals(ErrorKind.INVALID_STATE, error.kind());
    assertFalse(error.isRetryable());
    assertEquals("the library is already initialized", error.getMessage());
    assertEquals(Optional.empty(), error.dataSourceCode());
    assertEquals(Optional.empty(), error.dataSourceMessage());
    assertTrue(LIBRARY.isInitialized());

    LIBRARY.shutdown();
    assertFalse(LIBRARY.isInitialized());
    error = assertThrows(ConnectorException.class, LIBRARY::shutdown);
    assertEquals(ErrorKind.INVALID_STATE, error.kind());
    assertEquals("the library is not initialized", error.getMessage());

    // After shutdown the library can be initialized again, here with no directory.
    LIBRARY.initialize(LibrarySettings.builder().build());
    assertTrue(LIBRARY.isInitialized());
    LIBRARY.shutdown();
  }

  @Test
  void textTheCApiCannotReceiveIsAnInvalidRequest() {
    ConnectorException error =
        assertThrows(
            ConnectorException.class, () -> NativeMethods.libraryInitialize("/opt/a\0b", null));
    assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
    assertEquals("the ADBC driver directory contains U+0000", error.getMessage());
    assertFalse(LIBRARY.isInitialized());
  }
}
