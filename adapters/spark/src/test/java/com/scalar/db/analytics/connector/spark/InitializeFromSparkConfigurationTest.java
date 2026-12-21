package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.LibrarySettings;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The adapter initializes the library from the Spark configuration on its first use, in a JVM of
 * its own.
 */
class InitializeFromSparkConfigurationTest {
  @TempDir static Path directory;

  private static LocalSpark spark;

  @BeforeAll
  static void start() {
    spark =
        LocalSpark.start(
            directory,
            Map.of(
                SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_KEY,
                directory.resolve("adbc").toString()));
    // A SQL user can set the key in the session, but the adapter reads the application's
    // SparkConf, so this does not name the ODBC driver directory.
    spark.session.sql(
        "SET " + SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_KEY + "=" + directory.resolve("sql"));
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  @Test
  void theFirstCallInitializesTheLibraryFromTheSparkConfigurationAndTheEnvironment() {
    ConnectorLibrary library = SparkConnectorLibrary.get();
    assertTrue(library.isInitialized());
    assertEquals(
        Optional.of(
            LibrarySettings.builder()
                .adbcDriverDirectory(directory.resolve("adbc"))
                .odbcDriverDirectory(
                    Paths.get(System.getenv(SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_VARIABLE)))
                .build()),
        SparkConnectorLibrary.initializedSettings());

    // Later calls return the same library without initializing it again, which the library
    // would refuse.
    assertSame(library, SparkConnectorLibrary.get());
    assertSame(library, SparkConnectorLibrary.get());
  }

  @Test
  void tasksGetTheSameInitializedLibrary() {
    ConnectorLibrary library = SparkConnectorLibrary.get();
    List<Integer> libraries = spark.libraryInTasks(8);
    assertEquals(Collections.nCopies(8, System.identityHashCode(library)), libraries);
  }
}
