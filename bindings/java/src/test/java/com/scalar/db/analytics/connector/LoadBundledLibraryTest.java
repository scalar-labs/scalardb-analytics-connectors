package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Opening the connector library a jar carries, in a JVM of its own. */
class LoadBundledLibraryTest {
  private static final Path LIBRARY = Paths.get(System.getProperty("connector.library"));
  private static final Path JNI_LIBRARY = Paths.get(System.getProperty("connector.jniLibrary"));

  @Test
  void bothBundledLibrariesAreExtractedByContentAndLoaded(@TempDir Path directory)
      throws Exception {
    Path extractDirectory = directory.resolve("extracted");
    System.setProperty(BundledLibrary.EXTRACT_DIRECTORY_PROPERTY, extractDirectory.toString());

    ConnectorLibrary library = ConnectorLibrary.loadBundled();
    assertEquals(LIBRARY.getFileName(), library.file().getFileName());
    assertEquals(extractDirectory.toRealPath(), library.file().getParent().getParent());
    assertEquals(64, library.file().getParent().getFileName().toString().length());
    assertArrayEquals(Files.readAllBytes(LIBRARY), Files.readAllBytes(library.file()));
    assertEquals("rwx------", PosixFilePermissions.toString(
        Files.getPosixFilePermissions(extractDirectory)));
    assertFalse(library.isInitialized());

    // The JNI library is extracted beside it, in a directory named by its own content.
    Path jniLibrary = BundledLibrary.extract(BundledLibrary.JNI_LIBRARY);
    assertEquals(JNI_LIBRARY.getFileName(), jniLibrary.getFileName());
    assertEquals(extractDirectory.toRealPath(), jniLibrary.toRealPath().getParent().getParent());
    assertArrayEquals(Files.readAllBytes(JNI_LIBRARY), Files.readAllBytes(jniLibrary));

    // Extracting again reuses the files and leaves nothing else behind.
    assertSame(library, ConnectorLibrary.loadBundled());
    assertSame(library, ConnectorLibrary.load(library.file()));
    try (Stream<Path> entries = Files.list(extractDirectory)) {
      assertEquals(2, entries.count());
    }

    assertThrows(IllegalStateException.class, () -> ConnectorLibrary.load(LIBRARY));
  }

  @Test
  void aDirectoryOthersCanWriteToIsRefused(@TempDir Path directory) throws Exception {
    Path shared =
        Files.createDirectory(
            directory.resolve("shared"),
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwxrwxrwx")));
    Files.setPosixFilePermissions(shared, PosixFilePermissions.fromString("rwxrwxrwx"));
    String resource = BundledLibrary.resource(BundledLibrary.CONNECTOR_LIBRARY);
    assertThrows(java.io.IOException.class, () -> BundledLibrary.extract(resource, shared));
  }

  @Test
  void aJarWithoutTheLibraryIsReported(@TempDir Path directory) {
    assertThrows(
        UnsupportedOperationException.class,
        () -> BundledLibrary.extract("/no/such/libconnector_api.so", directory));
  }

  @Test
  void platformsAreNamedByOperatingSystemAndArchitecture() {
    assertEquals("linux-x86_64", BundledLibrary.platform("Linux", "amd64"));
    assertEquals("linux-aarch64", BundledLibrary.platform("Linux", "aarch64"));
    assertEquals("osx-aarch64", BundledLibrary.platform("Mac OS X", "aarch64"));
    assertEquals("osx-x86_64", BundledLibrary.platform("Mac OS X", "x86_64"));
    assertThrows(
        UnsupportedOperationException.class,
        () -> BundledLibrary.platform("Windows 11", "amd64"));
  }
}
