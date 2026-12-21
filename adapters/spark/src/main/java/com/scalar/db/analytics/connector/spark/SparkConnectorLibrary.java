package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.ErrorKind;
import com.scalar.db.analytics.connector.LibrarySettings;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkEnv;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The connector library of this JVM, loaded and initialized for Spark.
 *
 * <p>The adapter owns the library in a Spark driver or executor ("Units and concurrency" in the
 * connector contract): the first call of {@link #get()} in the JVM opens the library and
 * initializes it with the settings of the application's {@link SparkConf}, unless another component
 * in the process has already initialized it. The adapter never shuts the library down, because
 * Spark never unloads it.
 *
 * <p>The settings are read from the {@code SparkConf} the application started with, which is the
 * same on the driver and on every executor, and not from the session's SQL configuration, which a
 * SQL user can change with {@code SET}: the driver directories name directories from which the
 * process loads native code. A directory that the Spark configuration does not name comes from the
 * environment variable that the DuckDB extension reads.
 *
 * <p>The settings are read once per JVM. A later {@code SparkContext} in the same JVM uses the
 * library as the first one initialized it.
 */
public final class SparkConnectorLibrary {
  /**
   * The Spark configuration key naming an existing connector library file, {@code
   * libconnector_api}, to open instead of the one the jar carries, such as the distribution
   * package's {@code lib/libconnector_api.so}. A process that also loads the DuckDB extension names
   * the file the extension uses, so that the process holds one instance of the library.
   */
  public static final String LIBRARY_FILE_KEY = "spark.scalardb.analytics.connectors.libraryFile";

  /** The Spark configuration key naming the directory from which ADBC drivers are loaded. */
  public static final String ADBC_DRIVER_DIRECTORY_KEY =
      "spark.scalardb.analytics.connectors.adbcDriverDirectory";

  /** The Spark configuration key naming the directory from which ODBC drivers are loaded. */
  public static final String ODBC_DRIVER_DIRECTORY_KEY =
      "spark.scalardb.analytics.connectors.odbcDriverDirectory";

  /** The environment variable naming the ADBC driver directory, as for the DuckDB extension. */
  public static final String ADBC_DRIVER_DIRECTORY_VARIABLE =
      "SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY";

  /** The environment variable naming the ODBC driver directory, as for the DuckDB extension. */
  public static final String ODBC_DRIVER_DIRECTORY_VARIABLE =
      "SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY";

  private static final Logger logger = LoggerFactory.getLogger(SparkConnectorLibrary.class);

  /** The library once opened and initialized in this JVM. */
  private static volatile Initialized initialized;

  private SparkConnectorLibrary() {}

  /**
   * Returns the connector library of this JVM, opening and initializing it on the first call.
   *
   * <p>It may be called from any thread, on the driver and on executors. A call that fails leaves
   * nothing cached, so the next call tries again.
   *
   * @throws IllegalStateException if no Spark application runs in this JVM yet, or the library
   *     cannot be initialized; the cause of the latter is the {@link ConnectorException}
   * @throws IllegalArgumentException if a configured value is not a valid path
   * @throws java.io.UncheckedIOException if the configured library file does not exist, or the
   *     jar's libraries cannot be extracted
   * @throws UnsupportedOperationException if the jar carries no libraries for the running platform
   * @throws UnsatisfiedLinkError if the library file is not a connector library of the binding's
   *     version, or another class loader in this JVM already loaded the binding
   */
  public static ConnectorLibrary get() {
    Initialized current = initialized;
    if (current != null) {
      return current.library;
    }
    SparkEnv env = SparkEnv.get();
    if (env == null) {
      throw new IllegalStateException(
          "the connector library is initialized from the Spark configuration, and no Spark"
              + " application runs in this JVM yet");
    }
    return get(env.conf(), System.getenv());
  }

  /**
   * Returns the library, initializing it with the settings of {@code conf} and {@code environment}.
   */
  static synchronized ConnectorLibrary get(SparkConf conf, Map<String, String> environment) {
    if (initialized != null) {
      return initialized.library;
    }
    LibraryConfiguration configuration = LibraryConfiguration.read(conf, environment);
    ConnectorLibrary library =
        configuration.libraryFile().isPresent()
            ? ConnectorLibrary.load(configuration.libraryFile().get())
            : ConnectorLibrary.loadBundled();
    Optional<LibrarySettings> settings = initialize(library, configuration);
    if (settings.isPresent()) {
      logger.info(
          "Initialized the connector library {} with {}",
          library.file(),
          configuration.describeWithPaths());
    } else {
      logger.info(
          "Using the connector library {}, which another component of this process initialized"
              + " with its own driver directories",
          library.file());
    }
    initialized = new Initialized(library, settings);
    return library;
  }

  /**
   * Initializes the library unless another component of the process already did, and returns the
   * settings it was initialized with here.
   */
  private static Optional<LibrarySettings> initialize(
      ConnectorLibrary library, LibraryConfiguration configuration) {
    if (library.isInitialized()) {
      return Optional.empty();
    }
    LibrarySettings settings = configuration.settings();
    try {
      library.initialize(settings);
      return Optional.of(settings);
    } catch (ConnectorException e) {
      // Another component, such as the DuckDB extension in the same process, initialized the
      // library since the check above. The library is then that component's, as if it had been
      // initialized before.
      if (e.kind() == ErrorKind.INVALID_STATE && library.isInitialized()) {
        return Optional.empty();
      }
      throw new IllegalStateException(
          "could not initialize the connector library with "
              + configuration.describeSources()
              + ": "
              + e.getMessage(),
          e);
    }
  }

  /**
   * Returns the settings with which this class initialized the library, empty if another component
   * did or the library is not initialized yet. For the tests.
   */
  static Optional<LibrarySettings> initializedSettings() {
    Initialized current = initialized;
    return current == null ? Optional.empty() : current.settings;
  }

  private static final class Initialized {
    final ConnectorLibrary library;
    final Optional<LibrarySettings> settings;

    Initialized(ConnectorLibrary library, Optional<LibrarySettings> settings) {
      this.library = library;
      this.settings = settings;
    }
  }
}
