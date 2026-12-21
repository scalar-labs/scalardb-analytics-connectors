package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Files that are not a connector library, in a JVM of its own. */
class OpenUnusableLibraryTest {
  private static final Path LIBRARY = Paths.get(System.getProperty("connector.library"));
  private static final Path JNI_LIBRARY = Paths.get(System.getProperty("connector.jniLibrary"));

  @Test
  void anUnusableFileIsRefusedAndLeavesNothingOpen(@TempDir Path directory) throws Exception {
    Path text = Files.write(directory.resolve("text.so"), "text".getBytes(StandardCharsets.UTF_8));
    UnsatisfiedLinkError error =
        assertThrows(UnsatisfiedLinkError.class, () -> ConnectorLibrary.load(text));
    assertTrue(
        error.getMessage().startsWith("cannot use the connector library "), error.getMessage());

    // A library that does not export the C API, such as the JNI library itself.
    error = assertThrows(UnsatisfiedLinkError.class, () -> ConnectorLibrary.load(JNI_LIBRARY));
    assertTrue(
        error.getMessage().contains("does not export scalardb_analytics_connector_api"),
        error.getMessage());

    // The JNI library is loaded, but no connector library is open.
    ConnectorException notOpen =
        assertThrows(ConnectorException.class, NativeMethods::libraryIsInitialized);
    assertEquals(ErrorKind.INVALID_STATE, notOpen.kind());

    // A connector library still opens afterwards.
    ConnectorLibrary library = ConnectorLibrary.load(LIBRARY);
    assertFalse(library.isInitialized());
    // The JNI library opens one connector library per process.
    assertThrows(
        IllegalStateException.class, () -> NativeMethods.openConnectorApi(LIBRARY.toString()));
  }
}
