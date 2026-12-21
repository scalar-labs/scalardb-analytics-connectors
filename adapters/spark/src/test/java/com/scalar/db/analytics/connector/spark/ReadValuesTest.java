package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Literal;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Reads of the test Connector's table {@code values}, which has a column of every Analytics type
 * and returns a row of values and a row of nulls, through the catalog, in a JVM of its own.
 *
 * <p>The test Connector plans only a read of the whole table remotely, so any filter or projection
 * comes back in a local plan, which the adapter runs over the remote rows; Spark then applies its
 * filters again.
 */
class ReadValuesTest {
  @TempDir static Path directory;
  private static LocalSpark spark;

  @BeforeAll
  static void start() {
    Map<String, String> conf =
        new HashMap<>(TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-read-values")));
    conf.put("spark.sql.session.timeZone", "UTC");
    conf.put("spark.sql.datetime.java8API.enabled", "true");
    spark = LocalSpark.start(directory, conf);
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  private static List<Row> rows(String sql) {
    return spark.session.sql(sql).collectAsList();
  }

  private static String scan(Dataset<Row> query) {
    return query.queryExecution().executedPlan().toString();
  }

  @Test
  void everyTypeArrivesAsItsSparkType() {
    List<Row> rows = rows("SELECT * FROM cat.test.public.values");
    assertEquals(2, rows.size());
    Row values = rows.get(0);
    Row nulls = rows.get(1);
    assertEquals(true, values.getAs("b"));
    assertEquals((byte) 7, (byte) values.getAs("i8"));
    assertEquals((short) 7, (short) values.getAs("i16"));
    assertEquals(42, (int) values.getAs("i32"));
    assertEquals(42L, (long) values.getAs("i64"));
    assertEquals((short) 7, (short) values.getAs("u8"));
    assertEquals(7, (int) values.getAs("u16"));
    assertEquals(42L, (long) values.getAs("u32"));
    assertEquals(new BigDecimal("42"), values.getAs("u64"));
    assertEquals(0.5f, (float) values.getAs("f32"));
    assertEquals(2.5, (double) values.getAs("f64"));
    // The unscaled 1050 in Decimal32, Decimal64, and Decimal128, and with a scale of -2.
    assertEquals(new BigDecimal("10.50"), values.getAs("d32"));
    assertEquals(new BigDecimal("10.50"), values.getAs("dec"));
    assertEquals(new BigDecimal("10.50"), values.getAs("d128"));
    assertEquals(new BigDecimal("105000"), values.getAs("neg"));
    assertEquals("text", values.getAs("txt"));
    assertArrayEquals(new byte[] {1, 2}, values.getAs("blb"));
    assertEquals(LocalDate.of(2026, 1, 2), values.getAs("d"));
    assertEquals("10:20:30.123456", values.getAs("t"));
    assertEquals(LocalDateTime.of(2026, 1, 2, 10, 20, 30), values.getAs("ts"));
    assertEquals(Instant.parse("2026-01-02T10:20:30Z"), values.getAs("tstz"));
    assertEquals(Duration.ofSeconds(3), values.getAs("dur"));
    // 1 month, 2 days, and 3 seconds, in microseconds.
    assertEquals(new CalendarInterval(1, 2, 3_000_000L), values.getAs("iv"));
    assertEquals("6f1e1c2a-0000-4000-8000-000000000001", values.getAs("u"));
    assertEquals("{\"a\":1}", values.getAs("j"));
    assertEquals((short) 2026, (short) values.getAs("y"));
    assertEquals("10:00:00+09", values.getAs("tz"));
    assertEquals("pending", values.getAs("e"));
    assertEquals(List.of("text"), values.getList(values.fieldIndex("arr")));
    assertEquals(Map.of("text", 42L), values.getJavaMap(values.fieldIndex("m")));
    assertEquals(42L, values.getStruct(values.fieldIndex("st")).getLong(0));
    for (int i = 0; i < nulls.size(); i++) {
      assertTrue(nulls.isNullAt(i), nulls.schema().fields()[i].name());
    }
    // Every batch and stream was released.
    assertEquals(0, ArrowUtils.rootAllocator().getAllocatedMemory());
  }

  @Test
  void valuesReadAsSqlText() {
    // The same values through SQL, as text, which does not depend on the Java API's types.
    List<String> text =
        rows(
                "SELECT CAST(d32 AS STRING), CAST(neg AS STRING), CAST(u64 AS STRING),"
                    + " CAST(iv AS STRING), CAST(dur AS STRING), t FROM cat.test.public.values"
                    + " WHERE d32 IS NOT NULL")
            .stream()
            .map(row -> row.mkString("|"))
            .collect(Collectors.toList());
    assertEquals(
        List.of(
            "10.50|105000|42|1 months 2 days 3 seconds|INTERVAL '0 00:00:03' DAY TO SECOND"
                + "|10:20:30.123456"),
        text);
  }

  @Test
  void aProjectionIsRunByTheAdapterOverTheWholeTable() {
    Dataset<Row> query = spark.session.sql("SELECT txt, i32 FROM cat.test.public.values");
    assertEquals(
        List.of("text|42", "null|null"),
        query.collectAsList().stream().map(row -> row.mkString("|")).collect(Collectors.toList()));
    String plan = scan(query);
    assertTrue(
        plan.contains("ScalarDBAnalyticsScan cat.test.public.values PushedPredicates: []"), plan);
    assertTrue(plan.contains("LocalPlan: [Project]"), plan);
  }

  @Test
  void everyFilterIsAppliedBySpark() {
    Map<String, Integer> matches = new HashMap<>();
    matches.put("i32 = 42", 1);
    matches.put("i32 <> 42", 0);
    matches.put("i32 > 41 AND i64 <= 42", 1);
    matches.put("i32 IS NULL", 1);
    matches.put("i32 <=> NULL", 1);
    matches.put("NOT (i32 <=> 42)", 1);
    matches.put("NOT (i32 = 42)", 0);
    matches.put("i32 IN (1, 42)", 1);
    matches.put("i32 IN (1, NULL)", 0);
    matches.put("u8 = 7 OR f64 > 3", 1);
    matches.put("u64 = 42", 1);
    matches.put("d32 = 10.50 AND dec = 10.50 AND neg = 105000", 1);
    matches.put("t = '10:20:30.123456'", 1);
    matches.put("t > '10:20:30'", 1);
    matches.put("u = '6f1e1c2a-0000-4000-8000-000000000001'", 1);
    matches.put("upper(u) = '6F1E1C2A-0000-4000-8000-000000000001'", 1);
    matches.put("e = 'pending' AND y = 2026", 1);
    matches.put("txt LIKE 'te%'", 1);
    matches.put("st.f = 42", 1);
    matches.put("tstz = TIMESTAMP '2026-01-02 10:20:30'", 1);
    matches.put("ts = TIMESTAMP_NTZ '2026-01-02 10:20:30'", 1);
    matches.put("dur = INTERVAL '3' SECOND", 1);
    // A long IN list and many filters, which the library must accept as one plan.
    matches.put(
        "i32 IN ("
            + java.util.stream.IntStream.range(0, 100)
                .mapToObj(Integer::toString)
                .collect(Collectors.joining(", "))
            + ", 42)",
        1);
    matches.put(
        java.util.stream.IntStream.range(0, 60)
            .mapToObj(i -> "i64 <> " + (1000 + i))
            .collect(Collectors.joining(" AND ")),
        1);
    for (Map.Entry<String, Integer> filter : matches.entrySet()) {
      Dataset<Row> query =
          spark.session.sql("SELECT i32 FROM cat.test.public.values WHERE " + filter.getKey());
      assertEquals((long) filter.getValue(), query.count(), filter.getKey() + "\n" + scan(query));
    }
  }

  @Test
  void countReadsOneColumn() {
    assertEquals(2L, rows("SELECT count(*) FROM cat.test.public.values").get(0).getLong(0));
  }

  /**
   * The builder offers the predicates it translates and returns all of them to Spark, and a
   * callback that fails leaves what an earlier one pushed.
   */
  @Test
  void theBuilderKeepsItsStateWhenACallbackFails() throws Exception {
    SparkConnectorCatalog catalog =
        (SparkConnectorCatalog) spark.session.sessionState().catalogManager().catalog("cat");
    ScanBuilder builder =
        ((SupportsRead) catalog.loadTable(Identifier.of(new String[] {"test", "public"}, "values")))
            .newScanBuilder(CaseInsensitiveStringMap.empty());
    SupportsPushDownV2Filters filters = (SupportsPushDownV2Filters) builder;
    Predicate offered =
        new Predicate(
            ">",
            new org.apache.spark.sql.connector.expressions.Expression[] {
              Expressions.column("i32"), new LiteralValue<>(1, DataTypes.IntegerType)
            });
    Predicate local =
        new Predicate(
            "STARTS_WITH",
            new org.apache.spark.sql.connector.expressions.Expression[] {
              Expressions.column("txt"),
              new LiteralValue<>(
                  org.apache.spark.unsafe.types.UTF8String.fromString("te"), DataTypes.StringType)
            });
    assertArrayEquals(
        new Predicate[] {offered, local}, filters.pushPredicates(new Predicate[] {offered, local}));
    assertArrayEquals(new Predicate[] {offered}, filters.pushedPredicates());

    // A predicate whose literal fails as Spark's own code might.
    Predicate failing =
        new Predicate(
            "=",
            new org.apache.spark.sql.connector.expressions.Expression[] {
              Expressions.column("i32"),
              new Literal<Object>() {
                @Override
                public Object value() {
                  throw new IllegalStateException("a failing callback");
                }

                @Override
                public org.apache.spark.sql.types.DataType dataType() {
                  return DataTypes.IntegerType;
                }
              }
            });
    assertThrows(
        IllegalStateException.class,
        () ->
            filters.pushPredicates(
                new Predicate[] {
                  new Predicate(
                      "IS_NULL",
                      new org.apache.spark.sql.connector.expressions.Expression[] {
                        Expressions.column("i64")
                      }),
                  failing
                }));
    assertArrayEquals(new Predicate[] {offered}, filters.pushedPredicates());
    // The columns Spark needs, each with its whole type, also when Spark needs part of a struct.
    ((SupportsPushDownRequiredColumns) builder)
        .pruneColumns(new StructType().add("txt", DataTypes.StringType).add("st", new StructType()));
    Scan scan = builder.build();
    StructType table = spark.session.table("cat.test.public.values").schema();
    assertEquals(
        new StructType(
            new org.apache.spark.sql.types.StructField[] {table.apply("txt"), table.apply("st")}),
        scan.readSchema());
    assertEquals("ScalarDBAnalyticsScan cat.test.public.values (not planned)", scan.toString());
    // The test Connector reads the whole table and leaves the filter and the projection to a local
    // plan, which the adapter runs.
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.values PushedPredicates: [i32 > 1], ReadColumns: [b,"
            + " i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, d32, dec, d128, neg, txt, blb, d, t,"
            + " ts, tstz, dur, iv, u, j, y, tz, e, arr, m, st], LocalPlan: [Project, Filter]",
        scan.description());
    assertEquals(scan.description(), scan.toString());
    assertEquals(1, scan.toBatch().planInputPartitions().length);
  }
}
