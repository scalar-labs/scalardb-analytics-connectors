package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.LibrarySettings;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.SparkConf;

/**
 * How the adapter loads and initializes the connector library in this process, read from the
 * application's {@link SparkConf} with the DuckDB extension's environment variables as the fallback
 * for the driver directories.
 *
 * <p>An empty value counts as unset. A relative path is resolved against the JVM's working
 * directory. Messages name the key or the variable a value came from, never the value.
 */
final class LibraryConfiguration {
  private final Optional<Path> libraryFile;
  private final Directory adbcDriverDirectory;
  private final Directory odbcDriverDirectory;

  private LibraryConfiguration(
      Optional<Path> libraryFile, Directory adbcDriverDirectory, Directory odbcDriverDirectory) {
    this.libraryFile = libraryFile;
    this.adbcDriverDirectory = adbcDriverDirectory;
    this.odbcDriverDirectory = odbcDriverDirectory;
  }

  /**
   * Reads the configuration from a Spark configuration and an environment.
   *
   * @throws IllegalArgumentException if a value is not a valid path
   */
  static LibraryConfiguration read(SparkConf conf, Map<String, String> environment) {
    return new LibraryConfiguration(
        value(conf, SparkConnectorLibrary.LIBRARY_FILE_KEY)
            .map(value -> path(value, SparkConnectorLibrary.LIBRARY_FILE_KEY)),
        Directory.read(
            "ADBC",
            conf,
            SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_KEY,
            environment,
            SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_VARIABLE),
        Directory.read(
            "ODBC",
            conf,
            SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_KEY,
            environment,
            SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_VARIABLE));
  }

  /** Returns the connector library file to open instead of the jar's, if configured. */
  Optional<Path> libraryFile() {
    return libraryFile;
  }

  /** Returns the settings to initialize the library with. */
  LibrarySettings settings() {
    LibrarySettings.Builder settings = LibrarySettings.builder();
    adbcDriverDirectory.path.ifPresent(settings::adbcDriverDirectory);
    odbcDriverDirectory.path.ifPresent(settings::odbcDriverDirectory);
    return settings.build();
  }

  /**
   * Describes where each driver directory comes from, without the paths, for messages that may
   * reach a SQL user.
   */
  String describeSources() {
    return adbcDriverDirectory.describe(false) + " and " + odbcDriverDirectory.describe(false);
  }

  /** Describes each driver directory with its path and where it comes from, for the log. */
  String describeWithPaths() {
    return adbcDriverDirectory.describe(true) + " and " + odbcDriverDirectory.describe(true);
  }

  /** Returns a non-empty value of a Spark configuration key. */
  private static Optional<String> value(SparkConf conf, String key) {
    return conf.contains(key) ? nonEmpty(conf.get(key)) : Optional.empty();
  }

  private static Optional<String> nonEmpty(String value) {
    return value == null || value.isEmpty() ? Optional.empty() : Optional.of(value);
  }

  /**
   * Converts a value to an absolute path. The exception names where the value came from and why it
   * is invalid, but not the value, which {@link InvalidPathException#getMessage()} would include.
   */
  private static Path path(String value, String source) {
    try {
      return Paths.get(value).toAbsolutePath().normalize();
    } catch (InvalidPathException e) {
      throw new IllegalArgumentException(source + " is not a valid path: " + e.getReason());
    }
  }

  /** A driver directory and where it comes from. */
  private static final class Directory {
    private final String driverKind;
    private final Optional<Path> path;

    /** The key or environment variable that named the directory; null when neither did. */
    private final String source;

    private Directory(String driverKind, Optional<Path> path, String source) {
      this.driverKind = driverKind;
      this.path = path;
      this.source = source;
    }

    static Directory read(
        String driverKind,
        SparkConf conf,
        String key,
        Map<String, String> environment,
        String variable) {
      Optional<String> configured = value(conf, key);
      if (configured.isPresent()) {
        return new Directory(driverKind, Optional.of(path(configured.get(), key)), key);
      }
      Optional<String> inherited = nonEmpty(environment.get(variable));
      if (inherited.isPresent()) {
        String source = "the environment variable " + variable;
        return new Directory(driverKind, Optional.of(path(inherited.get(), source)), source);
      }
      return new Directory(driverKind, Optional.empty(), null);
    }

    String describe(boolean withPath) {
      if (path.isEmpty()) {
        return "no " + driverKind + " driver directory";
      }
      return "the "
          + driverKind
          + " driver directory "
          + (withPath ? path.get() + " " : "")
          + "from "
          + source;
    }
  }
}
