package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.spark.ScanReads.read;
import static com.scalar.db.analytics.connector.spark.ScanReads.readerRows;
import static com.scalar.db.analytics.connector.spark.ScanReads.rows;
import static com.scalar.db.analytics.connector.spark.ScanReads.scan;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Results with remote work, through Spark, against the test Connector's table {@code
 * remote_values}, in a JVM of its own. Its rows are those of {@code values}: a row of values and a
 * row of nulls. The test Connector plans it as a SQL Connector would: the filter remotely unless
 * it compares a Float or Double column, then the projection; under a filter left local, it reads
 * the scalar columns the local plan uses remotely, in reverse order. A remote filter on a Blob
 * column is unsupported. It does not evaluate its remote filter, so the reader's rows show
 * whether the adapter ran anything locally.
 */
class RemotePlansTest {
  @TempDir static Path directory;
  private static LocalSpark spark;

  @BeforeAll
  static void start() {
    Map<String, String> conf =
        new HashMap<>(TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-remote-plans")));
    conf.putAll(TestCatalogs.behaviorConf("b", TestCatalogs.options("spark-remote-plans-b")));
    conf.put("spark.sql.session.timeZone", "UTC");
    spark = LocalSpark.start(directory, conf);
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  @AfterEach
  void everyReadIsClosed() {
    assertEquals(0, ArrowUtils.rootAllocator().getAllocatedMemory());
  }

  private static ScanBuilder builder(String catalog, String namespace, String table)
      throws Exception {
    TableCatalog tables =
        (TableCatalog) spark.session.sessionState().catalogManager().catalog(catalog);
    return ((SupportsRead) tables.loadTable(Identifier.of(namespace.split("\\."), table)))
        .newScanBuilder(CaseInsensitiveStringMap.empty());
  }

  /**
   * A filter and a projection offered together are one request, which the Connector runs whole:
   * the adapter adopts it without a local plan, and its reader returns the remote stream as it is.
   */
  @Test
  void aCompletePushdownRunsOnlyTheRemotePlan() throws Exception {
    Dataset<Row> query =
        spark.session.sql("SELECT txt, i32 FROM cat.test.public.remote_values WHERE i32 = 42");
    assertEquals(List.of("text|42"), rows(query));
    ConnectorScan scan = scan(query);
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.remote_values PushedPredicates: [i32 IS NOT NULL,"
            + " i32 = 42], ReadColumns: [i32, txt], LocalPlan: []",
        scan.description());
    assertEquals(1, scan.requests());
    // The test Connector does not evaluate its remote filter: both rows reach Spark, which
    // filters again, so the adapter ran nothing of the request itself.
    assertEquals(List.of("42|text", "null|null"), readerRows(scan));
    assertEquals(1, scan.requests());
    String plan = query.queryExecution().executedPlan().toString();
    assertTrue(plan.matches("(?s).*Filter .*i32#\\d+ = 42.*BatchScan.*"), plan);
    // Without a filter, the projection alone is the complete request.
    ConnectorScan projection =
        scan(spark.session.sql("SELECT u8, b FROM cat.test.public.remote_values"));
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.remote_values PushedPredicates: [],"
            + " ReadColumns: [b, u8], LocalPlan: []",
        projection.description());
    assertEquals(List.of("true|7", "null|null"), readerRows(projection));
  }

  /**
   * A filter the Connector leaves local runs over a remote output whose columns are in another
   * order than the base schema's and the scan's: the local plan's references are positions in the
   * remote output.
   */
  @Test
  void aPartialPushdownRunsTheLocalPlanOverRemoteColumns() throws Exception {
    Dataset<Row> query =
        spark.session.sql(
            "SELECT txt, i32 FROM cat.test.public.remote_values WHERE f64 > 2.0D AND i32 = 42");
    assertEquals(List.of("text|42"), rows(query));
    ConnectorScan scan = scan(query);
    String description = scan.description();
    assertTrue(
        description.endsWith("ReadColumns: [txt, f64, i32], LocalPlan: [Project, Filter]"),
        description);
    // The scan's columns are in the table's order; the local filter keeps the row of values.
    assertEquals(List.of("42|2.5|text"), readerRows(scan));
    // A filter that removes the row of values too.
    Dataset<Row> none =
        spark.session.sql(
            "SELECT txt FROM cat.test.public.remote_values WHERE f64 < 2.0D AND i32 = 42");
    assertEquals(List.of(), readerRows(scan(none)));
  }

  /**
   * A column that only the local filter uses is read remotely and dropped by the local projection.
   * Spark always needs its filters' columns, so the builder is called here as Spark would call it
   * for a scan whose filters it did not apply again.
   */
  @Test
  void aColumnOnlyTheLocalPlanUsesIsMappedAndDropped() throws Exception {
    ScanBuilder builder = builder("cat", "test.public", "remote_values");
    ((SupportsPushDownV2Filters) builder)
        .pushPredicates(
            new Predicate[] {
              new Predicate(
                  ">",
                  new org.apache.spark.sql.connector.expressions.Expression[] {
                    Expressions.column("f32"), new LiteralValue<>(0.25f, DataTypes.FloatType)
                  })
            });
    ((SupportsPushDownRequiredColumns) builder)
        .pruneColumns(new StructType().add("txt", DataTypes.StringType));
    ConnectorScan scan = (ConnectorScan) builder.build();
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.remote_values PushedPredicates: [f32 > 0.25],"
            + " ReadColumns: [txt, f32], LocalPlan: [Project, Filter]",
        scan.description());
    assertEquals(List.of("text"), readerRows(scan));
  }

  /**
   * A request the Connector does not support leaves Spark's plan as it was built, and the next
   * request is adopted: here the request without the filter, complete.
   */
  @Test
  void anUnsupportedRequestLeavesSparksPlanAndTheNextIsAdopted() throws Exception {
    Dataset<Row> query =
        spark.session.sql("SELECT i32 FROM cat.test.public.remote_values WHERE blb = X'0102'");
    assertEquals(List.of("42"), rows(query));
    ConnectorScan scan = scan(query);
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.remote_values PushedPredicates: [],"
            + " ReadColumns: [i32, blb], LocalPlan: []",
        scan.description());
    assertEquals(2, scan.requests());
    assertEquals(
        new StructType().add("i32", DataTypes.IntegerType).add("blb", DataTypes.BinaryType)
            .simpleString(),
        scan.readSchema().simpleString());
    String plan = query.queryExecution().executedPlan().toString();
    assertTrue(plan.matches("(?s).*Filter .*blb#\\d+.*BatchScan.*"), plan);
    // Both rows: the filter is Spark's alone.
    List<String> read = readerRows(scan);
    assertEquals(2, read.size());
    assertTrue(read.get(0).startsWith("42|"), read.toString());
    assertEquals("null|null", read.get(1));
  }

  /**
   * A planning error keeps nothing in the scan: it stays unplanned, and its next use plans again
   * rather than reading a result of the failed attempt.
   */
  @Test
  void aPlanningErrorLeavesTheScanUnplanned() throws Exception {
    ConnectorScan scan =
        (ConnectorScan) builder("b", "x", "break-connection-planning").build();
    for (int attempt = 1; attempt <= 2; attempt++) {
      SparkConnectorException error = assertThrows(SparkConnectorException.class, scan::toBatch);
      assertTrue(error.getMessage().contains("connection: "), error.getMessage());
      assertEquals(attempt, scan.requests());
      assertEquals(
          "ScalarDBAnalyticsScan b.x.`break-connection-planning` (not planned)", scan.toString());
    }
  }

  /**
   * The executor reads the remote execution the driver adopted, restored from its encoding, with
   * the planned stream columns: it does not plan again.
   */
  @Test
  void theReaderRunsTheAdoptedRemoteExecution() throws Exception {
    ConnectorScan scan =
        scan(
            spark.session.sql(
                "SELECT i16, u16 FROM cat.test.public.remote_values"
                    + " WHERE f32 = CAST(0.5 AS FLOAT)"));
    Batch batch = scan.toBatch();
    assertEquals(1, scan.requests());
    ConnectorScan.RemoteReadPartition partition =
        (ConnectorScan.RemoteReadPartition) batch.planInputPartitions()[0];
    ConnectorReaderFactory factory = (ConnectorReaderFactory) batch.createReaderFactory();
    // The stream is the remote projection's, in its order, not the table's.
    assertEquals(3, factory.streamColumns.size());
    assertTrue(factory.streamColumns.get(0).startsWith("f32"), factory.streamColumns.toString());
    assertTrue(factory.streamColumns.get(1).startsWith("u16"), factory.streamColumns.toString());
    assertTrue(factory.streamColumns.get(2).startsWith("i16"), factory.streamColumns.toString());
    for (int i = 0; i < 2; i++) {
      assertEquals(List.of("7|7|0.5"), read(factory, partition, scan.readSchema()));
    }
    assertEquals(1, scan.requests());
  }
}
