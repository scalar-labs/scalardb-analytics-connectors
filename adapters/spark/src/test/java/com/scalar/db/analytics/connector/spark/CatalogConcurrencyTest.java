package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.ErrorKind;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Requests from several threads at once each run on a session of their own, so a request that
 * blocks holds up no other.
 */
class CatalogConcurrencyTest {
  private static final int THREADS = 8;
  private static final int ROUNDS = 10;

  @Test
  void requestsOnManyThreadsRunAtOnce(@TempDir Path directory) throws Exception {
    // The catalog needs Spark running in the JVM.
    LocalSpark spark = LocalSpark.start(directory, Map.of());
    try {
      SparkConnectorCatalog catalog =
          TestCatalogs.open(
              "cat", TestCatalogs.options("spark-concurrency", "metadataTimeout", "10s"));
      Identifier orders = Identifier.of(new String[] {"test", "public"}, "orders");
      @SuppressWarnings("deprecation")
      Object expectedSchema = catalog.loadTable(orders).schema();
      Identifier[] expectedTables = catalog.listTables(new String[] {"test", "public"});

      ExecutorService executor = Executors.newFixedThreadPool(THREADS + 1);
      try {
        // A request that blocks until its timeout, on a session of its own; the timeout leaves
        // the other requests ample time on a slow machine.
        Future<Throwable> blocked =
            executor.submit(
                () ->
                    assertThrows(
                        SparkConnectorException.class,
                        () -> catalog.loadTable(Identifier.of(new String[] {"test"}, "block"))));
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> requests = new ArrayList<>();
        for (int thread = 0; thread < THREADS; thread++) {
          requests.add(
              executor.submit(
                  () -> {
                    start.await();
                    for (int round = 0; round < ROUNDS; round++) {
                      Table table = catalog.loadTable(orders);
                      @SuppressWarnings("deprecation")
                      Object schema = table.schema();
                      assertEquals(expectedSchema, schema);
                      assertArrayEquals(
                          expectedTables, catalog.listTables(new String[] {"test", "public"}));
                      assertArrayEquals(new String[][] {{"test"}}, catalog.listNamespaces());
                    }
                    return null;
                  }));
        }
        start.countDown();
        for (Future<?> request : requests) {
          request.get(30, TimeUnit.SECONDS);
        }
        // Every other request finished while the blocked one still waited.
        assertFalse(blocked.isDone());
        Throwable error = blocked.get(30, TimeUnit.SECONDS);
        assertEquals(ErrorKind.TIMEOUT, ((ConnectorException) error.getCause()).kind());
      } catch (ExecutionException e) {
        throw new AssertionError(e.getCause());
      } finally {
        executor.shutdownNow();
      }
    } finally {
      spark.close();
    }
  }
}
