package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.LibrarySettings;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;

/** Reading the library's settings from a Spark configuration and the environment. */
class LibraryConfigurationTest {
  private static final String ADBC_KEY = SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_KEY;
  private static final String ODBC_KEY = SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_KEY;
  private static final String ADBC_VARIABLE = SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_VARIABLE;
  private static final String ODBC_VARIABLE = SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_VARIABLE;

  private static SparkConf conf(String... keysAndValues) {
    SparkConf conf = new SparkConf(false);
    for (int i = 0; i < keysAndValues.length; i += 2) {
      conf.set(keysAndValues[i], keysAndValues[i + 1]);
    }
    return conf;
  }

  @Test
  void theSparkConfigurationNamesBothDirectories() {
    LibraryConfiguration configuration =
        LibraryConfiguration.read(
            conf(ADBC_KEY, "/opt/adbc", ODBC_KEY, "/opt/odbc"),
            Map.of(ADBC_VARIABLE, "/env/adbc", ODBC_VARIABLE, "/env/odbc"));
    assertEquals(
        LibrarySettings.builder()
            .adbcDriverDirectory(Paths.get("/opt/adbc"))
            .odbcDriverDirectory(Paths.get("/opt/odbc"))
            .build(),
        configuration.settings());
    assertEquals(Optional.empty(), configuration.libraryFile());
    assertEquals(
        "the ADBC driver directory from "
            + ADBC_KEY
            + " and the ODBC driver directory from "
            + ODBC_KEY,
        configuration.describeSources());
    assertEquals(
        "the ADBC driver directory /opt/adbc from "
            + ADBC_KEY
            + " and the ODBC driver directory /opt/odbc from "
            + ODBC_KEY,
        configuration.describeWithPaths());
  }

  @Test
  void theEnvironmentNamesADirectoryTheSparkConfigurationDoesNot() {
    LibraryConfiguration configuration =
        LibraryConfiguration.read(
            conf(ODBC_KEY, "/opt/odbc"),
            Map.of(ADBC_VARIABLE, "/env/adbc", ODBC_VARIABLE, "/env/odbc"));
    assertEquals(
        LibrarySettings.builder()
            .adbcDriverDirectory(Paths.get("/env/adbc"))
            .odbcDriverDirectory(Paths.get("/opt/odbc"))
            .build(),
        configuration.settings());
    assertEquals(
        "the ADBC driver directory from the environment variable "
            + ADBC_VARIABLE
            + " and the ODBC driver directory from "
            + ODBC_KEY,
        configuration.describeSources());
  }

  @Test
  void withNeitherThereIsNoDirectory() {
    LibraryConfiguration configuration = LibraryConfiguration.read(conf(), Map.of());
    assertEquals(LibrarySettings.builder().build(), configuration.settings());
    assertEquals(
        "no ADBC driver directory and no ODBC driver directory", configuration.describeSources());
  }

  @Test
  void anEmptyValueCountsAsUnset() {
    // An empty key falls back to the variable; an empty variable means no directory.
    LibraryConfiguration configuration =
        LibraryConfiguration.read(
            conf(ADBC_KEY, "", ODBC_KEY, "", SparkConnectorLibrary.LIBRARY_FILE_KEY, ""),
            Map.of(ADBC_VARIABLE, "/env/adbc", ODBC_VARIABLE, ""));
    assertEquals(
        LibrarySettings.builder().adbcDriverDirectory(Paths.get("/env/adbc")).build(),
        configuration.settings());
    assertEquals(Optional.empty(), configuration.libraryFile());
  }

  @Test
  void aRelativePathIsResolvedAgainstTheWorkingDirectory() {
    // As with an archive that Spark unpacks into an executor's working directory.
    LibraryConfiguration configuration =
        LibraryConfiguration.read(
            conf(ADBC_KEY, "drivers/./adbc", SparkConnectorLibrary.LIBRARY_FILE_KEY, "lib/x.so"),
            Map.of(ODBC_VARIABLE, "odbc"));
    Path workingDirectory = Paths.get("").toAbsolutePath();
    LibrarySettings settings = configuration.settings();
    assertEquals(
        Optional.of(workingDirectory.resolve("drivers/adbc")), settings.adbcDriverDirectory());
    assertEquals(Optional.of(workingDirectory.resolve("odbc")), settings.odbcDriverDirectory());
    assertEquals(Optional.of(workingDirectory.resolve("lib/x.so")), configuration.libraryFile());
  }

  @Test
  void anInvalidPathIsNamedByItsSourceNotItsValue() {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () -> LibraryConfiguration.read(conf(ADBC_KEY, "/opt/secret\0name"), Map.of()));
    assertEquals(ADBC_KEY + " is not a valid path: Nul character not allowed", error.getMessage());
    assertEquals(null, error.getCause());

    error =
        assertThrows(
            IllegalArgumentException.class,
            () -> LibraryConfiguration.read(conf(), Map.of(ODBC_VARIABLE, "/opt/secret\0name")));
    assertEquals(
        "the environment variable "
            + ODBC_VARIABLE
            + " is not a valid path: Nul character not allowed",
        error.getMessage());

    error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                LibraryConfiguration.read(
                    conf(SparkConnectorLibrary.LIBRARY_FILE_KEY, "/opt/secret\0name"), Map.of()));
    assertFalse(error.getMessage().contains("secret"));
    assertTrue(error.getMessage().startsWith(SparkConnectorLibrary.LIBRARY_FILE_KEY));
  }
}
