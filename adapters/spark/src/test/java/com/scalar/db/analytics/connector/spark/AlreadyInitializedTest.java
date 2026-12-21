package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.LibrarySettings;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * An application that embeds Spark and owns the library initializes it first; the adapter then uses
 * it as it is ("Units an adapter holds" in the adapter conventions).
 */
class AlreadyInitializedTest {
  @Test
  void theAdapterUsesALibraryTheApplicationInitialized(@TempDir Path directory) {
    ConnectorLibrary owned = ConnectorLibrary.loadBundled();
    owned.initialize(LibrarySettings.builder().build());

    try (LocalSpark spark =
        LocalSpark.start(
            directory,
            Map.of(
                SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_KEY,
                directory.resolve("adbc").toString()))) {
      assertSame(owned, SparkConnectorLibrary.get());
      assertTrue(owned.isInitialized());
      // Its own settings are not used.
      assertEquals(Optional.empty(), SparkConnectorLibrary.initializedSettings());
      assertEquals(Collections.nCopies(4, System.identityHashCode(owned)), spark.libraryInTasks(4));
    }
    // The adapter never shuts the library down; its owner does.
    assertTrue(owned.isInitialized());
    owned.shutdown();
  }
}
