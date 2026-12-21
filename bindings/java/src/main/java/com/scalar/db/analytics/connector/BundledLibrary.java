package com.scalar.db.analytics.connector;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Set;

/**
 * The native libraries a jar carries for each platform, and their extraction to files that can be
 * loaded.
 *
 * <p>The jar carries two libraries for each platform, as the resources {@code
 * com/scalar/db/analytics/connector/native/<os>-<arch>/<file>}: the JNI library {@code
 * libconnector_api_jni.<so|dylib>} and the connector library {@code libconnector_api.<so|dylib>}.
 * Each is extracted to {@code <directory>/<SHA-256 of its bytes>/}, keeping its file name. The
 * directory is the system property {@value #EXTRACT_DIRECTORY_PROPERTY}, by default {@code
 * scalardb-analytics-connector-<user>} in {@code java.io.tmpdir}. A file already extracted with
 * the same content is reused, so JVMs extracting the same jar share one file and never write a
 * file another JVM is loading.
 */
final class BundledLibrary {
  /** The JNI library's name, as {@link System#mapLibraryName} takes it. */
  static final String JNI_LIBRARY = "connector_api_jni";

  /** The connector library's name, as {@link System#mapLibraryName} takes it. */
  static final String CONNECTOR_LIBRARY = "connector_api";

  /** The system property naming the directory into which the library is extracted. */
  static final String EXTRACT_DIRECTORY_PROPERTY =
      "scalardb.analytics.connector.extractDirectory";

  private static final String RESOURCE_DIRECTORY = "/com/scalar/db/analytics/connector/native/";

  private BundledLibrary() {}

  /**
   * Extracts a library, {@link #JNI_LIBRARY} or {@link #CONNECTOR_LIBRARY}, for the running
   * platform and returns the extracted file.
   */
  static Path extract(String library) {
    try {
      return extract(resource(library), extractDirectory());
    } catch (IOException e) {
      throw new UncheckedIOException("could not extract " + System.mapLibraryName(library), e);
    }
  }

  /** Returns the resource of a library for the running platform. */
  static String resource(String library) {
    return RESOURCE_DIRECTORY
        + platform(System.getProperty("os.name"), System.getProperty("os.arch"))
        + "/"
        + System.mapLibraryName(library);
  }

  /** Returns the resource directory name of a platform, such as {@code linux-x86_64}. */
  static String platform(String osName, String osArch) {
    String os;
    if (osName.startsWith("Linux")) {
      os = "linux";
    } else if (osName.startsWith("Mac OS X")) {
      os = "osx";
    } else {
      throw new UnsupportedOperationException("no connector library is built for " + osName);
    }
    String arch;
    switch (osArch) {
      case "amd64":
      case "x86_64":
        arch = "x86_64";
        break;
      case "aarch64":
      case "arm64":
        arch = "aarch64";
        break;
      default:
        throw new UnsupportedOperationException("no connector library is built for " + osArch);
    }
    return os + "-" + arch;
  }

  /** Extracts a library resource into a directory and returns the extracted file. */
  static Path extract(String resource, Path directory) throws IOException {
    if (BundledLibrary.class.getResource(resource) == null) {
      throw new UnsupportedOperationException(
          "this jar carries no native library at " + resource + " for the running platform");
    }
    createPrivateDirectory(directory);
    Path temporary = Files.createTempFile(directory, "extract-", ".tmp");
    try {
      MessageDigest digest = sha256();
      try (InputStream input = BundledLibrary.class.getResourceAsStream(resource);
          OutputStream output = new DigestOutputStream(Files.newOutputStream(temporary), digest)) {
        input.transferTo(output);
      }
      Path file =
          directory
              .resolve(hex(digest.digest()))
              .resolve(Paths.get(resource).getFileName().toString());
      if (!Files.exists(file)) {
        Files.createDirectories(file.getParent());
        try {
          Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE);
        } catch (FileAlreadyExistsException e) {
          // Another JVM extracted the same content first, on a file system where an atomic move
          // does not replace the target. Where it does, as with rename(2), it replaces that file
          // with one of the same content, leaving the file another JVM opened unchanged.
        }
      }
      return file;
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  private static Path extractDirectory() {
    String configured = System.getProperty(EXTRACT_DIRECTORY_PROPERTY);
    if (configured != null && !configured.isEmpty()) {
      return Paths.get(configured);
    }
    return Paths.get(
        System.getProperty("java.io.tmpdir"),
        "scalardb-analytics-connector-" + System.getProperty("user.name"));
  }

  /**
   * Creates the directory, accessible only by its owner where the file system has POSIX
   * permissions, or checks that an existing one belongs to this user and that no one else can
   * write to it. Otherwise another user of a shared temporary directory could place a library there
   * for this JVM to load.
   */
  private static void createPrivateDirectory(Path directory) throws IOException {
    if (!directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      Files.createDirectories(directory);
      return;
    }
    if (!Files.isDirectory(directory)) {
      try {
        Files.createDirectories(
            directory,
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
      } catch (FileAlreadyExistsException e) {
        // Created concurrently; checked below.
      }
    }
    PosixFileAttributes attributes = Files.readAttributes(directory, PosixFileAttributes.class);
    String user = System.getProperty("user.name");
    Set<PosixFilePermission> permissions = attributes.permissions();
    if (!attributes.owner().getName().equals(user)
        || permissions.contains(PosixFilePermission.GROUP_WRITE)
        || permissions.contains(PosixFilePermission.OTHERS_WRITE)) {
      throw new IOException(
          directory
              + " must be a directory owned by "
              + user
              + " that no one else can write to; set "
              + EXTRACT_DIRECTORY_PROPERTY
              + " to another directory");
    }
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      // Every Java platform implements SHA-256.
      throw new AssertionError(e);
    }
  }

  private static String hex(byte[] bytes) {
    StringBuilder text = new StringBuilder(bytes.length * 2);
    for (byte value : bytes) {
      text.append(Character.forDigit((value >> 4) & 0xf, 16));
      text.append(Character.forDigit(value & 0xf, 16));
    }
    return text.toString();
  }
}
