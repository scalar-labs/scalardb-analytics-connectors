package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Opening a connector library file the caller names, in a JVM of its own. */
class LoadLibraryFileTest {
  private static final Path LIBRARY = Paths.get(System.getProperty("connector.library"));

  @Test
  void aLoadedFileIsLoadedOnceAndNoOtherFileAfterIt(@TempDir Path directory) throws Exception {
    ConnectorLibrary library = ConnectorLibrary.load(LIBRARY);
    assertEquals(LIBRARY.toRealPath(), library.file());
    assertFalse(library.isInitialized());

    // The same file, also through a symbolic link, is the same library.
    Path link = Files.createSymbolicLink(directory.resolve("link"), LIBRARY.toRealPath());
    assertSame(library, ConnectorLibrary.load(LIBRARY));
    assertSame(library, ConnectorLibrary.load(link));

    // A copy would be a second instance of the library in the process.
    Path copy = Files.copy(LIBRARY, directory.resolve(LIBRARY.getFileName()));
    IllegalStateException error =
        assertThrows(IllegalStateException.class, () -> ConnectorLibrary.load(copy));
    assertTrue(error.getMessage().contains(LIBRARY.toRealPath().toString()), error.getMessage());
    assertThrows(IllegalStateException.class, ConnectorLibrary::loadBundled);
  }

  @Test
  void anotherClassLoaderCannotLoadTheSameFile() throws Exception {
    ConnectorLibrary.load(LIBRARY);
    // The same classes and bundled libraries, as a second copy of the same jar would carry.
    URL classes = ConnectorLibrary.class.getProtectionDomain().getCodeSource().getLocation();
    URL libraries = Paths.get(System.getProperty("connector.bundledLibraries")).toUri().toURL();
    try (URLClassLoader loader =
        new URLClassLoader(
            new URL[] {classes, libraries}, ClassLoader.getPlatformClassLoader())) {
      Method load =
          loader
              .loadClass(ConnectorLibrary.class.getName())
              .getMethod("load", Path.class);
      InvocationTargetException error =
          assertThrows(InvocationTargetException.class, () -> load.invoke(null, LIBRARY));
      assertTrue(error.getCause() instanceof UnsatisfiedLinkError, error.getCause().toString());
      assertTrue(
          error.getCause().getMessage().contains("one class loader"),
          error.getCause().getMessage());
    }
  }

  @Test
  void aMissingFileIsReported(@TempDir Path directory) {
    assertThrows(
        java.io.UncheckedIOException.class,
        () -> ConnectorLibrary.load(directory.resolve("missing")));
  }
}
