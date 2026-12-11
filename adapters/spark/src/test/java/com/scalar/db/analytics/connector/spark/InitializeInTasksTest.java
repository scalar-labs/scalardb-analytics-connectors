package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.LibrarySettings;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Executors initialize the library on their first use, as the driver does; concurrent first calls
 * initialize it once.
 */
class InitializeInTasksTest {
  @Test
  void concurrentTasksInitializeTheLibraryOnce(@TempDir Path directory) throws Exception {
    try (LocalSpark spark = LocalSpark.start(directory, Map.of())) {
      // The first calls in the JVM are the tasks', on LocalSpark.THREADS threads at once.
      List<Integer> libraries = spark.libraryInTasks(4 * LocalSpark.THREADS);

      ConnectorLibrary library = SparkConnectorLibrary.get();
      assertTrue(library.isInitialized());
      assertEquals(
          Collections.nCopies(4 * LocalSpark.THREADS, System.identityHashCode(library)), libraries);
      // Neither directory is in the Spark configuration, so both come from the environment.
      assertEquals(
          Optional.of(
              LibrarySettings.builder()
                  .adbcDriverDirectory(
                      Paths.get(
                          System.getenv(SparkConnectorLibrary.ADBC_DRIVER_DIRECTORY_VARIABLE)))
                  .odbcDriverDirectory(
                      Paths.get(
                          System.getenv(SparkConnectorLibrary.ODBC_DRIVER_DIRECTORY_VARIABLE)))
                  .build()),
          SparkConnectorLibrary.initializedSettings());

      // Threads that are not Spark's get it too.
      int threads = 8;
      ExecutorService executor = Executors.newFixedThreadPool(threads);
      try {
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ConnectorLibrary>> results = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
          results.add(
              executor.submit(() -> {
                start.await();
                return SparkConnectorLibrary.get();
              }));
        }
        start.countDown();
        for (Future<ConnectorLibrary> result : results) {
          assertEquals(library, result.get(30, TimeUnit.SECONDS));
        }
      } finally {
        executor.shutdownNow();
      }
    }
  }
}
