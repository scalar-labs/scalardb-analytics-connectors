package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorLibrary;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The Spark configuration can name an existing connector library file, such as the one the DuckDB
 * extension of the same process uses, instead of the jar's.
 */
class LibraryFileTest {
  @Test
  void theAdapterOpensTheConfiguredLibraryFile(@TempDir Path directory) throws Exception {
    Path file = Paths.get(System.getProperty("connector.library"));
    try (LocalSpark spark =
        LocalSpark.start(
            directory, Map.of(SparkConnectorLibrary.LIBRARY_FILE_KEY, file.toString()))) {
      ConnectorLibrary library = SparkConnectorLibrary.get();
      assertEquals(file.toRealPath(), library.file());
      assertTrue(library.isInitialized());
      // A caller that opens the same file gets the same library.
      assertEquals(library, ConnectorLibrary.load(file));
      assertEquals(
          Collections.nCopies(4, System.identityHashCode(library)), spark.libraryInTasks(4));
    }
  }
}
