package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.AnalyticsType;
import com.scalar.db.analytics.connector.MetadataValues;
import com.scalar.db.analytics.connector.PushdownResult;
import com.scalar.db.analytics.connector.RemoteExecution;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.types.CalendarIntervalType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Partial pushdown and the fully local fallback through Spark, against the test Connector, in a JVM
 * of its own. The test Connector plans only the table read remotely and returns the offered filter
 * and projection in a local plan, so each read here runs a local plan: the scan's reader is also
 * run on its own, so that what the local plan removed is seen before Spark filters again.
 */
class LocalPlanReadsTest {
  @TempDir static Path directory;
  private static LocalSpark spark;

  @BeforeAll
  static void start() {
    Map<String, String> conf =
        new HashMap<>(TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-local-plans")));
    conf.putAll(TestCatalogs.behaviorConf("b", TestCatalogs.options("spark-local-plans-b")));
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

  private static List<String> rows(Dataset<Row> query) {
    return query.collectAsList().stream()
        .map(row -> row.mkString("|"))
        .collect(Collectors.toList());
  }

  /** The adapter's scan of a query, as Spark planned it. */
  private static ConnectorScan scan(Dataset<Row> query) {
    SparkPlan plan = query.queryExecution().sparkPlan();
    for (SparkPlan leaf : CollectionConverters.asJava(plan.collectLeaves())) {
      if (leaf instanceof BatchScanExec) {
        return (ConnectorScan) ((BatchScanExec) leaf).scan();
      }
    }
    throw new AssertionError("no scan in " + plan);
  }

  /** The rows the scan's reader returns, before Spark applies its filters, as text. */
  private static List<String> readerRows(ConnectorScan scan) throws Exception {
    Batch batch = scan.toBatch();
    InputPartition[] partitions = batch.planInputPartitions();
    assertEquals(1, partitions.length);
    return read(batch.createReaderFactory(), partitions[0], scan.readSchema());
  }

  private static List<String> read(
      org.apache.spark.sql.connector.read.PartitionReaderFactory factory,
      InputPartition partition,
      StructType schema)
      throws Exception {
    List<String> rows = new ArrayList<>();
    try (PartitionReader<ColumnarBatch> reader = factory.createColumnarReader(partition)) {
      while (reader.next()) {
        ColumnarBatch batch = reader.get();
        assertTrue(batch.numRows() > 0, "an empty batch");
        for (int i = 0; i < batch.numRows(); i++) {
          InternalRow row = batch.getRow(i);
          List<String> values = new ArrayList<>();
          for (int j = 0; j < schema.size(); j++) {
            DataType type = schema.fields()[j].dataType();
            // ColumnarBatchRow.get reads no interval; getInterval does.
            Object value =
                row.isNullAt(j)
                    ? "null"
                    : type instanceof CalendarIntervalType ? row.getInterval(j) : row.get(j, type);
            values.add(String.valueOf(value));
          }
          rows.add(String.join("|", values));
        }
      }
    }
    return rows;
  }

  private static final String VALUE_COLUMNS =
      "b, i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, d32, dec, d128, neg, txt, blb, d, t,"
          + " ts, tstz, dur, iv, u, j, y, tz, e, arr, m, st";

  @Test
  void aProjectionIsALocalPlanOverTheRemoteRead() throws Exception {
    Dataset<Row> query = spark.session.sql("SELECT txt, i32 FROM cat.test.public.values");
    assertEquals(List.of("text|42", "null|null"), rows(query));
    ConnectorScan scan = scan(query);
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.values PushedPredicates: [], ReadColumns: ["
            + VALUE_COLUMNS
            + "], LocalPlan: [Project]",
        scan.description());
    assertEquals(1, scan.requests());
    // The read schema has the table's column order.
    assertEquals(List.of("42|text", "null|null"), readerRows(scan));
  }

  /**
   * The fully local fallback, {@code RemoteResult -> Filter -> Project}: the adopted result reads
   * the table once, and its reader returns only the rows and columns the query asked for.
   */
  @Test
  void theFullyLocalFallbackRunsInTheReaderOverOneRead() throws Exception {
    Dataset<Row> query =
        spark.session.sql("SELECT txt FROM cat.test.public.values WHERE i32 = 42 AND b");
    assertEquals(List.of("text"), rows(query));
    ConnectorScan scan = scan(query);
    String description = scan.description();
    assertTrue(
        description.startsWith("ScalarDBAnalyticsScan cat.test.public.values PushedPredicates: ["),
        description);
    String pushed = description.substring(0, description.indexOf("], ReadColumns"));
    assertTrue(pushed.contains("i32 = 42") && pushed.contains("b = true"), description);
    assertTrue(description.endsWith("], LocalPlan: [Project, Filter]"), description);
    // One request, planned once: the remote read of its result is the only read of the table.
    assertEquals(1, scan.requests());
    // The read schema has the filtered columns too, which Spark filters again; of the two rows,
    // the reader returns only the one the local filter keeps.
    assertEquals(List.of("true|42|text"), readerRows(scan));
    assertEquals(1, scan.requests());
  }

  /**
   * Each offered filter, run by the reader on the row of values and the row of nulls, keeps the rows
   * its Analytics type and three-valued logic keep.
   */
  @Test
  void eachTypesFiltersKeepTheRowsTheirMeaningKeeps() throws Exception {
    StructType schema = spark.session.table("cat.test.public.values").schema();
    // The value in the row of values, and whether the type has an order.
    Map<String, Object[]> columns = new LinkedHashMap<>();
    columns.put("b", new Object[] {"true", true});
    columns.put("i8", new Object[] {"7", true});
    columns.put("i16", new Object[] {"7", true});
    columns.put("i32", new Object[] {"42", true});
    columns.put("i64", new Object[] {"42", true});
    columns.put("u8", new Object[] {"7", true});
    columns.put("u16", new Object[] {"7", true});
    columns.put("u32", new Object[] {"42", true});
    columns.put("u64", new Object[] {"42", true});
    columns.put("f32", new Object[] {"0.5", true});
    columns.put("f64", new Object[] {"2.5", true});
    columns.put("d32", new Object[] {"10.50", true});
    columns.put("dec", new Object[] {"10.50", true});
    columns.put("d128", new Object[] {"10.50", true});
    columns.put("txt", new Object[] {"'text'", true});
    columns.put("blb", new Object[] {"X'0102'", true});
    columns.put("d", new Object[] {"'2026-01-02'", true});
    columns.put("t", new Object[] {"'10:20:30.123456'", true});
    columns.put("ts", new Object[] {"'2026-01-02 10:20:30'", true});
    columns.put("tstz", new Object[] {"'2026-01-02 10:20:30'", true});
    columns.put("dur", new Object[] {"INTERVAL '0 00:00:03' DAY TO SECOND", true});
    columns.put("u", new Object[] {"'6f1e1c2a-0000-4000-8000-000000000001'", false});
    columns.put("j", new Object[] {"'{\"a\":1}'", false});
    columns.put("y", new Object[] {"2026", false});
    columns.put("e", new Object[] {"'pending'", false});
    List<String> failures = new ArrayList<>();
    for (Map.Entry<String, Object[]> column : columns.entrySet()) {
      String c = column.getKey();
      String v = "CAST(" + column.getValue()[0] + " AS " + schema.apply(c).dataType().sql() + ")";
      Map<String, Integer> filters = new LinkedHashMap<>();
      filters.put(c + " = " + v, 1);
      filters.put(c + " <> " + v, 0);
      filters.put("NOT (" + c + " = " + v + ")", 0);
      filters.put(c + " = " + v + " OR " + c + " IS NULL", 2);
      filters.put(c + " IS NULL", 1);
      filters.put(c + " IS NOT NULL", 1);
      filters.put(c + " <=> " + v, 1);
      filters.put("NOT (" + c + " <=> " + v + ")", 1);
      filters.put(c + " IN (" + v + ", " + v + ")", 1);
      if ((Boolean) column.getValue()[1]) {
        filters.put(c + " < " + v, 0);
        filters.put(c + " <= " + v, 1);
        filters.put(c + " > " + v, 0);
        filters.put(c + " >= " + v, 1);
      }
      for (Map.Entry<String, Integer> filter : filters.entrySet()) {
        Dataset<Row> query =
            spark.session.sql("SELECT i32 FROM cat.test.public.values WHERE " + filter.getKey());
        ConnectorScan scan = scan(query);
        String description = scan.description();
        if (!description.endsWith("LocalPlan: [Project, Filter]")
            || description.contains("PushedPredicates: []")) {
          failures.add(filter.getKey() + ": not offered: " + description);
          continue;
        }
        int kept = readerRows(scan).size();
        if (kept != filter.getValue()) {
          failures.add(filter.getKey() + ": the reader kept " + kept);
        }
      }
    }
    assertEquals(List.of(), failures);
  }

  @Test
  void filtersOfManyBatches() throws Exception {
    // A row per batch: most batches have no row the filter keeps.
    Dataset<Row> sparse =
        spark.session.sql("SELECT value FROM b.batches.`50` WHERE value < 3 OR value = 49");
    assertEquals(List.of("0", "1", "2", "49"), rows(sparse));
    assertEquals(List.of("0", "1", "2", "49"), readerRows(scan(sparse)));
    Dataset<Row> dense = spark.session.sql("SELECT value FROM b.rows.`1000` WHERE value >= 990");
    assertEquals(10, rows(dense).size());
    assertEquals(10, readerRows(scan(dense)).size());
    assertEquals(
        5L,
        spark.session
            .sql("SELECT count(*) FROM b.rows.`1000` WHERE value BETWEEN 10 AND 14")
            .collectAsList()
            .get(0)
            .getLong(0));
  }

  /**
   * The test Connector's {@code unlowerable} table replaces the local filter with a comparison of
   * two interval literals, which the adapter does not lower: that result is rejected, its remote
   * execution closed, and the request without the filter adopted, with the filter left to Spark.
   */
  @Test
  void anUnlowerableResultIsRejectedAndAnotherRequestAdopted() throws Exception {
    StringWriter log = TestCatalogs.captureLog();
    Dataset<Row> query = spark.session.sql("SELECT value FROM b.x.unlowerable WHERE value > 0");
    assertEquals(List.of("1"), rows(query));
    ConnectorScan scan = scan(query);
    assertEquals(
        "ScalarDBAnalyticsScan b.x.unlowerable PushedPredicates: [], ReadColumns: [value],"
            + " LocalPlan: [Project]",
        scan.description());
    assertEquals(2, scan.requests());
    // Spark filters the rows of the adopted request.
    assertEquals(List.of("0", "1"), readerRows(scan));
    String logged = log.toString();
    assertTrue(
        logged.contains(
            "The Spark adapter rejected the planned result of request 1 of a read of"
                + " b.x.unlowerable: the local plan has a literal without a typed operand"),
        logged);
    // Without a filter, the first request is the one adopted.
    ConnectorScan unfiltered = scan(spark.session.sql("SELECT value FROM b.x.unlowerable"));
    assertEquals(List.of("0", "1"), readerRows(unfiltered));
    assertEquals(1, unfiltered.requests());
  }

  /**
   * A complete pushdown reads its stream as the requested columns, as before local plans. The test
   * Connector plans a complete result only for a bare read, which the scan never offers, so the
   * request is planned through the catalog here and read with the scan's reader.
   */
  @Test
  void aCompleteResultIsReadAsItsColumns() throws Exception {
    SparkConnectorCatalog catalog =
        TestCatalogs.open("complete", TestCatalogs.options("spark-local-plans-complete"));
    List<String> binding = List.of("rows", "5");
    List<BaseColumn> base =
        BaseColumn.of(
            MetadataValues.table(binding, MetadataValues.column("value", 1, AnalyticsType.BIG_INT))
                .tableMetadata());
    PushdownResult.Planned planned =
        (PushdownResult.Planned)
            catalog.planPushdown(
                "complete.rows.`5`",
                OfferedPlans.plan(binding, base, null, List.of()).toByteArray());
    assertFalse(planned.localPlan().isPresent());
    LocalPlans.Applied applied;
    byte[] encoded;
    try (RemoteExecution remoteExecution = planned.remoteExecution()) {
      applied = LocalPlans.apply(planned.remotePlan(), planned.localPlan(), binding, base, base);
      encoded = remoteExecution.encode();
    }
    assertEquals(List.of(), applied.localOperators);
    StructType schema =
        new StructType(new StructField[] {new StructField("value", DataTypes.LongType, true, org.apache.spark.sql.types.Metadata.empty())});
    ConnectorReaderFactory factory =
        new ConnectorReaderFactory(
            catalog.name(),
            "complete.rows.`5`",
            catalog.configuration(),
            applied.remote,
            schema,
            applied.program);
    assertEquals(
        List.of("0", "1", "2", "3", "4"),
        read(factory, new ConnectorScan.RemoteReadPartition(encoded), schema));
  }

  /**
   * Every column type, the adapter's own and Spark's Arrow columns, nested ones included, reads the
   * same through the rows a local filter keeps as without one.
   */
  @Test
  void everyColumnReadsTheSameThroughTheLocalFilter() throws Exception {
    Dataset<Row> all = spark.session.sql("SELECT * FROM cat.test.public.values");
    Dataset<Row> filtered =
        spark.session.sql("SELECT * FROM cat.test.public.values WHERE i32 = 42");
    List<Row> expected = all.collectAsList();
    List<Row> rows = filtered.collectAsList();
    assertEquals(1, rows.size());
    assertEquals(expected.get(0), rows.get(0));
    ConnectorScan scan = scan(filtered);
    assertTrue(scan.description().endsWith("LocalPlan: [Project, Filter]"), scan.description());
    assertEquals(1, readerRows(scan).size());
    // The row of nulls, through a filter that keeps only it.
    List<Row> nulls =
        spark.session.sql("SELECT * FROM cat.test.public.values WHERE i32 IS NULL").collectAsList();
    assertEquals(List.of(expected.get(1)), nulls);
  }
}
