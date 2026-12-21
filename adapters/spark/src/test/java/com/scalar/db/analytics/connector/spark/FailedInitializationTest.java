package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.LibrarySettings;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Calls that fail leave nothing behind, so a later call can succeed; in a JVM without Spark. */
class FailedInitializationTest {
  @Test
  void failuresAreNotCached(@TempDir Path directory) {
    // No Spark application runs in this JVM, so there is no configuration to read.
    IllegalStateException noSpark =
        assertThrows(IllegalStateException.class, SparkConnectorLibrary::get);
    assertEquals(
        "the connector library is initialized from the Spark configuration, and no Spark"
            + " application runs in this JVM yet",
        noSpark.getMessage());

    // An invalid path is named by its key, not by its value.
    SparkConf invalid =
        new SparkConf(false).set(SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_KEY, "/secret\0");
    IllegalArgumentException invalidPath =
        assertThrows(
            IllegalArgumentException.class, () -> SparkConnectorLibrary.get(invalid, Map.of()));
    assertFalse(invalidPath.getMessage().contains("secret"));

    // A library file that does not exist is the binding's error, which names the file.
    SparkConf missing =
        new SparkConf(false)
            .set(
                SparkConnectorLibrary.LIBRARY_FILE_KEY,
                directory.resolve("libconnector_api.so").toString());
    assertThrows(UncheckedIOException.class, () -> SparkConnectorLibrary.get(missing, Map.of()));
    assertEquals(Optional.empty(), SparkConnectorLibrary.initializedSettings());

    // The next call with a usable configuration succeeds.
    SparkConf valid =
        new SparkConf(false)
            .set(
                SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_KEY,
                directory.resolve("odbc").toString());
    ConnectorLibrary library = SparkConnectorLibrary.get(valid, Map.of());
    assertTrue(library.isInitialized());
    assertEquals(
        Optional.of(
            LibrarySettings.builder().odbcDriverDirectory(directory.resolve("odbc")).build()),
        SparkConnectorLibrary.initializedSettings());
    // Once initialized, get() needs no Spark application.
    assertEquals(library, SparkConnectorLibrary.get());
  }
}
