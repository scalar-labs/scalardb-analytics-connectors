package com.scalar.db.analytics.connector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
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
 *
 * <p>Connection option values may be credentials. The binding keeps them out of {@code toString},
 * exception messages and logs, and erases the copies it makes to pass them; the caller's own
 * strings cannot be erased.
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

  /**
   * Returns the library's static information: a JSON document with the library version and, for
   * each built-in Connector, its connection options and which of them hold secrets ("Static
   * information" in the connector contract). It is available before initialization.
   */
  public String staticInformation() {
    return NativeMethods.staticInformation();
  }

  /**
   * Opens a Data Source of the named Connector, with no limit on the time connecting takes.
   *
   * @see #openDataSource(String, Map, Duration)
   */
  public DataSource openDataSource(String connector, Map<String, String> options) {
    return dataSource(connector, options, 0);
  }

  /**
   * Opens a Data Source of the named Connector with its connection options.
   *
   * <p>The options are validated against the Connector's static information. Option values may be
   * secrets: they appear in no message, and the copies made to pass them are erased afterwards.
   *
   * @param connectionTimeout the limit on connecting while the Data Source and its sessions open,
   *     rounded up to whole milliseconds
   * @throws ConnectorException of kind {@link ErrorKind#INVALID_SETTINGS} for an unknown Connector
   *     or invalid options, naming the option; {@link ErrorKind#INVALID_STATE} if the library is not
   *     initialized; {@link ErrorKind#INVALID_REQUEST} for text the library cannot receive, such as
   *     text containing U+0000; or the kind of a Data Source failure
   * @throws IllegalArgumentException if the connection timeout is not positive
   */
  public DataSource openDataSource(
      String connector, Map<String, String> options, Duration connectionTimeout) {
    Objects.requireNonNull(connectionTimeout, "connectionTimeout");
    if (connectionTimeout.isNegative() || connectionTimeout.isZero()) {
      throw new IllegalArgumentException("the connection timeout must be positive");
    }
    return dataSource(connector, options, milliseconds(connectionTimeout));
  }

  /** Opens a Data Source; a timeout of 0 sets no limit. */
  private static DataSource dataSource(
      String connector, Map<String, String> options, long connectionTimeoutMilliseconds) {
    Objects.requireNonNull(connector, "connector");
    Objects.requireNonNull(options, "options");
    String[] keys = new String[options.size()];
    byte[][] values = new byte[options.size()][];
    try {
      int index = 0;
      for (Map.Entry<String, String> option : options.entrySet()) {
        String key = Objects.requireNonNull(option.getKey(), "an option key is null");
        // Messages name the key, never the value.
        String value =
            Objects.requireNonNull(option.getValue(), "the value of option `" + key + "` is null");
        keys[index] = key;
        values[index] = utf8(value, key);
        index++;
      }
      return NativeHandle.adopt(
          NativeMethods.dataSourceOpen(connector, keys, values, connectionTimeoutMilliseconds),
          dataSource -> new DataSource(connector, dataSource),
          NativeMethods::dataSourceClose);
    } finally {
      for (byte[] value : values) {
        if (value != null) {
          Arrays.fill(value, (byte) 0);
        }
      }
    }
  }

  /**
   * Encodes an option value as UTF-8 into an array of its exact length, erasing the buffer used.
   *
   * @throws ConnectorException of kind {@link ErrorKind#INVALID_REQUEST} for text that is not
   *     Unicode, such as an unpaired surrogate, which the library cannot receive
   */
  private static byte[] utf8(String value, String key) {
    CharsetEncoder encoder =
        StandardCharsets.UTF_8
            .newEncoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT);
    // Large enough for any text, so that the buffer never grows and leaves a copy behind.
    ByteBuffer buffer =
        ByteBuffer.allocate((int) Math.ceil(encoder.maxBytesPerChar() * (double) value.length()));
    try {
      CoderResult result = encoder.encode(CharBuffer.wrap(value), buffer, true);
      if (!result.isError()) {
        result = encoder.flush(buffer);
      }
      if (result.isError()) {
        result.throwException();
      }
      return Arrays.copyOf(buffer.array(), buffer.position());
    } catch (CharacterCodingException e) {
      throw new ConnectorException(
          ErrorKind.INVALID_REQUEST.code,
          false,
          "the value of option `" + key + "` is not Unicode text",
          null,
          null);
    } finally {
      Arrays.fill(buffer.array(), (byte) 0);
    }
  }

  /**
   * Creates a cancellation for metadata requests, which any thread may cancel.
   *
   * @throws ConnectorException if the library cannot create one
   */
  public Cancellation createCancellation() {
    return NativeHandle.adopt(
        NativeMethods.cancellationCreate(), Cancellation::new, NativeMethods::cancellationFree);
  }

  /** Converts a positive duration to whole milliseconds, rounding up and saturating. */
  static long milliseconds(Duration duration) {
    try {
      long milliseconds = duration.toMillis();
      return duration.equals(Duration.ofMillis(milliseconds))
          ? milliseconds
          : Math.addExact(milliseconds, 1);
    } catch (ArithmeticException e) {
      return Long.MAX_VALUE;
    }
  }

  @Override
  public String toString() {
    return "ConnectorLibrary{file=" + file + "}";
  }
}
