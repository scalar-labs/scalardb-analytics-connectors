package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Reads of the test Connector's read behaviors ({@link BehaviorCatalog}), each table a column
 * {@code value} with a row per position: results of every size, errors before and after rows,
 * timeouts, cancellation, and early closes, in a JVM of its own. After each test, every read has
 * released its stream and its allocator.
 */
class ReadBehaviorsTest {
  @TempDir static Path directory;
  private static LocalSpark spark;

  @BeforeAll
  static void start() {
    Map<String, String> conf =
        new HashMap<>(TestCatalogs.behaviorConf("b", TestCatalogs.options("spark-behaviors")));
    conf.putAll(
        TestCatalogs.behaviorConf(
            "quick", TestCatalogs.options("spark-behaviors-quick", "readTimeout", "1s")));
    spark = LocalSpark.start(directory, conf);
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  /** Every read closed what it opened, including its allocator, which Spark closes it by. */
  @AfterEach
  void everyReadIsClosed() throws Exception {
    // A task's reader closes when the task ends, which may follow the failure its query reported.
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!ArrowUtils.rootAllocator().getChildAllocators().isEmpty()
        && System.nanoTime() < deadline) {
      Thread.sleep(50);
    }
    assertEquals(List.of(), new ArrayList<>(ArrowUtils.rootAllocator().getChildAllocators()));
    assertEquals(0, ArrowUtils.rootAllocator().getAllocatedMemory());
    // And the cancel monitor no longer checks it.
    assertEquals(0, ConnectorPartitionReader.monitoredReads());
  }

  private static List<Row> rows(String sql) {
    return spark.session.sql(sql).collectAsList();
  }

  /** Returns the message and stack trace, with causes, of the query's failure. */
  private static String failure(String sql) {
    Throwable error = assertThrows(Throwable.class, () -> rows(sql));
    StringWriter trace = new StringWriter();
    error.printStackTrace(new PrintWriter(trace));
    return trace.toString();
  }

  @Test
  void anEmptyResultHasNoRows() {
    assertEquals(List.of(), rows("SELECT * FROM b.batches.`0`"));
    assertEquals(0L, rows("SELECT count(*) FROM b.batches.`0`").get(0).getLong(0));
  }

  @Test
  void manyBatchesAndLargeBatchesAreReadWhole() {
    Row batches = rows("SELECT count(*), sum(value), max(value) FROM b.batches.`1000`").get(0);
    assertEquals(1000L, batches.getLong(0));
    assertEquals(499_500L, batches.getLong(1));
    assertEquals(999L, batches.getLong(2));
    Row large = rows("SELECT count(*), sum(value) FROM b.rows.`100000`").get(0);
    assertEquals(100_000L, large.getLong(0));
    assertEquals(4_999_950_000L, large.getLong(1));
    // A filter the scan does not offer, which Spark applies.
    assertEquals(
        500L, rows("SELECT count(*) FROM b.batches.`1000` WHERE value % 2 = 0").get(0).getLong(0));
  }

  @Test
  void aLimitClosesTheReadEarly() {
    assertEquals(3, rows("SELECT value FROM b.batches.`1000` LIMIT 3").size());
    assertEquals(1, rows("SELECT value FROM b.`fail-after`.`5` LIMIT 1").size());
  }

  @Test
  void aReadThatFailsReportsTheKindAndTheDataSourceCode() {
    String beforeRows = failure("SELECT * FROM b.x.fail");
    assertTrue(
        beforeRows.contains(
            "SparkConnectorException: ScalarDB Analytics could not read b.x.fail in catalog b:"
                + " data source: the test source failed (Data Source code 40001)"),
        beforeRows);
    String afterRows = failure("SELECT * FROM b.`fail-after`.`2`");
    assertTrue(
        afterRows.contains(
            "ScalarDB Analytics could not read b.`fail-after`.`2` in catalog b: data source: the"
                + " test source failed (Data Source code 40001)"),
        afterRows);
    assertTrue(
        failure("SELECT * FROM b.x.`break-connection`")
            .contains("in catalog b: connection: the test connection broke"));
    assertTrue(failure("SELECT * FROM b.x.panic").contains("in catalog b: internal: "));
    // The Data Source's own message may hold user data, so it is not shown.
    assertFalse(beforeRows.contains("could not serialize"), beforeRows);
    assertFalse(afterRows.contains("could not serialize"), afterRows);
  }

  @Test
  void planningThatFailsFailsTheQueryWithItsKind() {
    String panic = failure("SELECT * FROM b.x.`panic-planning`");
    assertTrue(
        panic.contains(
            "ScalarDB Analytics could not plan a read of b.x.`panic-planning` in catalog b:"
                + " internal: "),
        panic);
    String broken = failure("SELECT * FROM b.x.`break-connection-planning`");
    assertTrue(broken.contains("in catalog b: connection: "), broken);
    // A table the Connector does not know is not read at all.
    assertTrue(
        failure("SELECT * FROM b.x.unknown")
            .contains(
                "ScalarDB Analytics could not plan a read of b.x.unknown in catalog b: the"
                    + " Connector did not plan any request"));
  }

  @Test
  void aReadThatExceedsItsTimeoutIsStopped() {
    assertTimeoutPreemptively(
        Duration.ofSeconds(30),
        () -> {
          String error = failure("SELECT * FROM quick.x.block");
          assertTrue(
              error.contains(
                  "ScalarDB Analytics could not read quick.x.block in catalog quick:"
                      + " timeout: "),
              error);
        });
  }

  /**
   * A cancelled job kills its task, whose pull waits in native code for a source that never
   * answers: the reader cancels the read, without Spark interrupting the thread.
   */
  @Test
  void aKilledTaskCancelsItsRead() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<List<Row>> query =
          executor.submit(() -> {
            spark.session.sparkContext().setJobGroup("blocked", "a read that blocks", false);
            return rows("SELECT * FROM b.x.block");
          });
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (spark.session.sparkContext().statusTracker().getActiveStageIds().length == 0) {
        assertTrue(System.nanoTime() < deadline, "the query never started");
        Thread.sleep(50);
      }
      // Let the task reach its first pull.
      Thread.sleep(1000);
      spark.session.sparkContext().cancelJobGroup("blocked");
      Exception error =
          assertThrows(Exception.class, () -> query.get(Background.WAIT_SECONDS, TimeUnit.SECONDS));
      StringWriter trace = new StringWriter();
      error.printStackTrace(new PrintWriter(trace));
      assertTrue(trace.toString().contains("cancelled"), trace.toString());
    } finally {
      executor.shutdownNow();
    }
    // The application goes on reading.
    assertEquals(2L, rows("SELECT count(*) FROM b.batches.`2`").get(0).getLong(0));
  }

  /**
   * A reader that fails while it opens, here on a remote execution that cannot be restored, closes
   * what it opened, down to its allocator, and throws the library's error.
   */
  @Test
  void aReaderThatFailsToOpenClosesWhatItOpened() {
    // The catalog initializes the library, as on an executor of a cluster.
    spark.session.sessionState().catalogManager().catalog("b");
    ConnectorReaderFactory factory =
        new ConnectorReaderFactory(
            "b",
            "b.x.broken",
            CatalogConfiguration.read(
                "b", new CaseInsensitiveStringMap(TestCatalogs.options("spark-behaviors"))),
            List.of(),
            new StructType(),
            LocalProgram.identity(List.of()));
    SparkConnectorException error =
        assertThrows(
            SparkConnectorException.class,
            () ->
                factory.createColumnarReader(
                    new ConnectorScan.RemoteReadPartition(new byte[] {1, 2, 3})));
    assertTrue(
        error.getMessage().startsWith("ScalarDB Analytics could not read b.x.broken in catalog b:"),
        error.getMessage());
    assertEquals(List.of(), new ArrayList<>(ArrowUtils.rootAllocator().getChildAllocators()));
  }

  @Test
  void readsRunAtOnceOnTheirOwnSessions() throws Exception {
    ExecutorService executor = Executors.newFixedThreadPool(LocalSpark.THREADS);
    try {
      List<Future<Long>> sums = new ArrayList<>();
      for (int i = 0; i < 2 * LocalSpark.THREADS; i++) {
        int batches = 100 + i;
        sums.add(
            executor.submit(() ->
                rows("SELECT sum(value) FROM b.batches.`" + batches + "`").get(0).getLong(0)));
      }
      for (int i = 0; i < sums.size(); i++) {
        long batches = 100 + i;
        assertEquals(batches * (batches - 1) / 2, sums.get(i).get(60, TimeUnit.SECONDS));
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /** The waits of the tests that run a query in the background. */
  private static final class Background {
    static final long WAIT_SECONDS = 30;
  }
}
