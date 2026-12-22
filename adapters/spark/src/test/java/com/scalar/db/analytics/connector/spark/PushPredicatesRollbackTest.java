package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.spark.ScanReads.readerRows;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.List;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Literal;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The Spark case of the adapter conventions' integration tests: a builder whose multi-predicate
 * callback, {@code pushPredicates}, fails after an earlier predicate of the same call was accepted
 * rolls back to its original state, in a JVM of its own.
 *
 * <p>Spark calls {@code pushPredicates} once per scan with every filter, and takes the returned
 * ones as filters it applies after the scan. When the call throws, Spark has been told nothing, so
 * a condition left behind by the failed call would be offered for a filter Spark never handed over,
 * and the reader would drop rows. The test Connector leaves filters to a local plan, which the
 * reader runs, so the reader's rows show which conditions the scan offered: in the {@code values}
 * table, the row of values has {@code i64 = 42} and {@code i32 = 42}, the row of nulls neither.
 */
class PushPredicatesRollbackTest {
  @TempDir static Path directory;
  private static LocalSpark spark;

  @BeforeAll
  static void start() {
    spark =
        LocalSpark.start(
            directory, TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-rollback")));
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  private static ScanBuilder builder() throws Exception {
    TableCatalog catalog =
        (TableCatalog) spark.session.sessionState().catalogManager().catalog("cat");
    return ((SupportsRead)
            catalog.loadTable(Identifier.of(new String[] {"test", "public"}, "values")))
        .newScanBuilder(CaseInsensitiveStringMap.empty());
  }

  private static Predicate predicate(String name, Expression... children) {
    return new Predicate(name, children);
  }

  /** {@code i64 IS NULL}, which translates: it keeps only the row of nulls. */
  private static final Predicate ACCEPTED =
      predicate("IS_NULL", Expressions.column("i64"));

  /** {@code i32 = <literal>}, whose literal fails when it is read, as Spark's code might. */
  private static final Predicate FAILING =
      predicate(
          "=",
          Expressions.column("i32"),
          new Literal<Object>() {
            @Override
            public Object value() {
              throw new IllegalStateException("a failing predicate");
            }

            @Override
            public DataType dataType() {
              return DataTypes.IntegerType;
            }
          });

  private static void assertCallFails(ScanBuilder builder) {
    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                ((SupportsPushDownV2Filters) builder)
                    .pushPredicates(new Predicate[] {ACCEPTED, FAILING}));
    assertEquals("a failing predicate", error.getMessage());
  }

  @Test
  void aFailedFirstCallLeavesNoFilter() throws Exception {
    ScanBuilder builder = builder();
    assertCallFails(builder);
    assertArrayEquals(
        new Predicate[0], ((SupportsPushDownV2Filters) builder).pushedPredicates());
    ((SupportsPushDownRequiredColumns) builder)
        .pruneColumns(new StructType().add("i32", DataTypes.IntegerType));
    ConnectorScan scan = (ConnectorScan) builder.build();
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.values PushedPredicates: [], ReadColumns: [b, i8,"
            + " i16, i32, i64, u8, u16, u32, u64, f32, f64, d32, dec, d128, neg, txt, blb, d, t,"
            + " ts, tstz, dur, iv, u, j, y, tz, e, arr, m, st], LocalPlan: [Project]",
        scan.description());
    // Both rows: the accepted IS NULL of the failed call was not offered.
    assertEquals(List.of("42", "null"), readerRows(scan));
  }

  @Test
  void aFailedLaterCallLeavesTheEarlierCallsFilters() throws Exception {
    ScanBuilder builder = builder();
    SupportsPushDownV2Filters filters = (SupportsPushDownV2Filters) builder;
    Predicate earlier =
        predicate(
            ">", Expressions.column("i32"), new LiteralValue<>(1, DataTypes.IntegerType));
    Predicate[] pushed = new Predicate[] {earlier};
    assertSame(pushed, filters.pushPredicates(pushed));
    assertCallFails(builder);
    assertArrayEquals(new Predicate[] {earlier}, filters.pushedPredicates());
    ((SupportsPushDownRequiredColumns) builder)
        .pruneColumns(new StructType().add("txt", DataTypes.StringType));
    ConnectorScan scan = (ConnectorScan) builder.build();
    assertEquals(
        new StructType().add("txt", DataTypes.StringType).simpleString(),
        scan.readSchema().simpleString());
    String description = scan.description();
    assertEquals(
        "ScalarDBAnalyticsScan cat.test.public.values PushedPredicates: [i32 > 1], ReadColumns:"
            + " [b, i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, d32, dec, d128, neg, txt, blb,"
            + " d, t, ts, tstz, dur, iv, u, j, y, tz, e, arr, m, st], LocalPlan: [Project, Filter]",
        description);
    // The earlier call's filter keeps the row of values; with the failed call's IS NULL as well,
    // no row would be left.
    assertEquals(List.of("text"), readerRows(scan));
  }
}
