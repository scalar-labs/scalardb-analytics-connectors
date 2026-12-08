package com.scalar.db.analytics.connector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Objects;

/**
 * The connector library, {@code libconnector_api}, opened in this JVM.
 *
 * <p>The binding calls the connector library through the JNI library {@code
 * libconnector_api_jni}, which the jar carries for each platform. The JNI library contains no
 * Connectors: it opens the connector library file that this class names and calls it through its C
 * API, as the DuckDB extension does.
 *
 * <p>A JVM opens one connector library file, from one class loader. {@link #load(Path)} opens an
 * existing file, such as the distribution package's {@code lib/libconnector_api.so}; use it when
 * anything else in the process, such as the DuckDB extension, also uses the library, so that the
 * process holds one instance of it. {@link #loadBundled()} opens the connector library the jar
 * carries for the running platform. A later load of the same file returns the same object; a load
 * of another file throws {@link IllegalStateException}.
 *
 * <p>The file is identified by its real path. The operating system opens a file that the process
 * has already loaded, such as through the DuckDB extension, as the library already loaded, so both
 * share its state, including initialization. A copy of the file is another instance with state of
 * its own.
 *
 * <p>Loading is separate from initialization. The library is initialized once per process by the
 * one component that owns it there, and every caller in the process shares it: a caller that does
 * not know whether it owns the library initializes it only when {@link #isInitialized()} is false
 * (see "Units and concurrency" in the connector contract).
 *
 * <p>The methods may be called from several threads at once.
 */
public final class ConnectorLibrary {
  /** The library loaded through this class, if any. */
  private static ConnectorLibrary loaded;

  private final Path file;

  private ConnectorLibrary(Path file) {
    this.file = file;
  }

  /**
   * Opens the connector library file at {@code libraryFile}, with the JNI library the jar carries.
   *
   * @throws IllegalStateException if another connector library file is already open
   * @throws UnsupportedOperationException if the jar carries no JNI library for the running
   *     platform
   * @throws UnsatisfiedLinkError if the file is not a connector library of this binding's version,
   *     or another class loader already loaded the binding
   */
  public static ConnectorLibrary load(Path libraryFile) {
    Objects.requireNonNull(libraryFile, "libraryFile");
    return open(libraryFile);
  }

  /**
   * Opens the connector library that the jar carries for the running platform, with the JNI
   * library the jar carries.
   *
   * @throws IllegalStateException if another connector library file is already open
   * @throws UnsupportedOperationException if the jar carries no libraries for the running platform
   * @throws UnsatisfiedLinkError if another class loader already loaded the binding
   */
  public static ConnectorLibrary loadBundled() {
    return open(BundledLibrary.extract(BundledLibrary.CONNECTOR_LIBRARY));
  }

  /** Opens a connector library file, which is identified by its real path. */
  private static synchronized ConnectorLibrary open(Path libraryFile) {
    Path file;
    try {
      file = libraryFile.toRealPath();
    } catch (IOException e) {
      throw new UncheckedIOException("could not find the connector library " + libraryFile, e);
    }
    if (loaded != null) {
      if (loaded.file.equals(file)) {
        return loaded;
      }
      throw new IllegalStateException(
          "the connector library " + loaded.file + " is already open, so " + file + " is not");
    }
    loadJniLibrary();
    NativeMethods.openConnectorApi(file.toString());
    loaded = new ConnectorLibrary(file);
    return loaded;
  }

  /**
   * Loads the JNI library the jar carries. Loading it again from this class loader does nothing;
   * the JVM refuses to load the file from a second class loader, which would otherwise call the
   * connector library through classes of its own.
   */
  private static void loadJniLibrary() {
    Path file = BundledLibrary.extract(BundledLibrary.JNI_LIBRARY);
    try {
      System.load(file.toString());
    } catch (UnsatisfiedLinkError e) {
      if (e.getMessage() != null && e.getMessage().contains("another classloader")) {
        UnsatisfiedLinkError error =
            new UnsatisfiedLinkError(
                "the JNI library "
                    + file
                    + " is already loaded by another class loader; a JVM loads the Java binding"
                    + " from one class loader only");
        error.initCause(e);
        throw error;
      }
      throw e;
    }
  }

  /** Returns the real path of the open connector library file. */
  public Path file() {
    return file;
  }

  /** Returns whether the library is initialized in this process. */
  public boolean isInitialized() {
    return NativeMethods.libraryIsInitialized();
  }

  /**
   * Initializes the library for this process.
   *
   * @throws ConnectorException of kind {@link ErrorKind#INVALID_STATE} if the library is already
   *     initialized
   */
  public void initialize(LibrarySettings settings) {
    Objects.requireNonNull(settings, "settings");
    NativeMethods.libraryInitialize(
        settings.adbcDriverDirectory().map(Path::toString).orElse(null),
        settings.odbcDriverDirectory().map(Path::toString).orElse(null));
  }

  /**
   * Shuts the library down. Data Sources still open become unusable; their calls throw {@link
   * ConnectorException} of kind {@link ErrorKind#INVALID_STATE}. Only the component that
   * initialized the library shuts it down.
   *
   * @throws ConnectorException of kind {@link ErrorKind#INVALID_STATE} if the library is not
   *     initialized
   */
  public void shutdown() {
    NativeMethods.libraryShutdown();
  }

  @Override
  public String toString() {
    return "ConnectorLibrary{file=" + file + "}";
  }
}
