package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DayTimeIntervalType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tables of the test Connector through the catalog: their schemas, the states of their table
 * metadata, and the operations a read-only catalog refuses.
 */
class CatalogTablesTest {
  @TempDir static Path directory;

  private static LocalSpark spark;
  private static SparkConnectorCatalog catalog;

  @BeforeAll
  static void start() {
    spark =
        LocalSpark.start(
            directory, TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-tables")));
    catalog = TestCatalogs.open("direct", TestCatalogs.options("spark-tables"));
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  private static Identifier table(String... names) {
    return Identifier.of(Arrays.copyOf(names, names.length - 1), names[names.length - 1]);
  }

  private static StructField nullable(String name, DataType type) {
    return DataTypes.createStructField(name, type, true);
  }

  /** The test Connector's {@code values} table: a column of every Analytics type kind. */
  @Test
  void everyAnalyticsTypeHasItsSparkType() throws Exception {
    Table values = catalog.loadTable(table("test", "public", "values"));
    StructType expected =
        DataTypes.createStructType(
            List.of(
                nullable("b", DataTypes.BooleanType),
                nullable("i8", DataTypes.ByteType),
                nullable("i16", DataTypes.ShortType),
                nullable("i32", DataTypes.IntegerType),
                nullable("i64", DataTypes.LongType),
                nullable("u8", DataTypes.ShortType),
                nullable("u16", DataTypes.IntegerType),
                nullable("u32", DataTypes.LongType),
                nullable("u64", DataTypes.createDecimalType(20, 0)),
                nullable("f32", DataTypes.FloatType),
                nullable("f64", DataTypes.DoubleType),
                nullable("d32", DataTypes.createDecimalType(9, 2)),
                nullable("dec", DataTypes.createDecimalType(10, 2)),
                nullable("d128", DataTypes.createDecimalType(38, 2)),
                nullable("neg", DataTypes.createDecimalType(12, 0)),
                nullable("txt", DataTypes.StringType),
                nullable("blb", DataTypes.BinaryType),
                nullable("d", DataTypes.DateType),
                nullable("t", DataTypes.StringType),
                nullable("ts", DataTypes.TimestampNTZType),
                nullable("tstz", DataTypes.TimestampType),
                nullable(
                    "dur",
                    DataTypes.createDayTimeIntervalType(
                        DayTimeIntervalType.DAY(), DayTimeIntervalType.SECOND())),
                nullable("iv", DataTypes.CalendarIntervalType),
                nullable("u", DataTypes.StringType),
                nullable("j", DataTypes.StringType),
                nullable("y", DataTypes.ShortType),
                nullable("tz", DataTypes.StringType),
                nullable("e", DataTypes.StringType),
                nullable("arr", DataTypes.createArrayType(DataTypes.StringType, true)),
                nullable(
                    "m", DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType, true)),
                nullable(
                    "st",
                    DataTypes.createStructType(List.of(nullable("f", DataTypes.LongType))))));
    @SuppressWarnings("deprecation")
    StructType schema = values.schema();
    assertEquals(expected, schema);
    assertEquals("direct.test.public.values", values.name());
    assertEquals(
        Map.of(ConnectorTable.TABLE_KIND, "TABLE", ConnectorTable.COMPLETE, "true"),
        values.properties());
    assertEquals(Set.of(TableCapability.BATCH_READ), values.capabilities());

    // Spark describes every type, including intervals.
    List<String> described =
        spark.session.sql("DESCRIBE TABLE cat.test.public.values").collectAsList().stream()
            .map(row -> row.getString(0) + " " + row.getString(1))
            .collect(Collectors.toList());
    assertEquals(31, described.size(), described.toString());
    assertTrue(described.contains("iv interval"), described.toString());
    assertTrue(described.contains("dur interval day to second"), described.toString());
    assertTrue(described.contains("ts timestamp_ntz"), described.toString());
    assertTrue(described.contains("u64 decimal(20,0)"), described.toString());
    assertTrue(described.contains("m map<string,bigint>"), described.toString());
  }

  @Test
  void aCompleteTableKeepsNullabilityAndNamesTheColumnsLeftOut() throws Exception {
    Table orders = catalog.loadTable(table("test", "public", "orders"));
    @SuppressWarnings("deprecation")
    StructType schema = orders.schema();
    assertEquals(
        DataTypes.createStructType(
            List.of(
                DataTypes.createStructField("id", DataTypes.LongType, false),
                nullable("amount", DataTypes.createDecimalType(10, 2)),
                nullable("reference", DataTypes.StringType),
                nullable("tags", DataTypes.createArrayType(DataTypes.StringType, true)))),
        schema);
    assertEquals(
        Map.of(
            ConnectorTable.TABLE_KIND, "TABLE",
            ConnectorTable.COMPLETE, "true",
            ConnectorTable.OMITTED_COLUMNS, "area (geometry has no Analytics type)"),
        orders.properties());

    Table view = catalog.loadTable(table("test", "public", "order_view"));
    assertEquals("VIEW", view.properties().get(ConnectorTable.TABLE_KIND));

    assertEquals(
        List.of("id", "amount", "reference", "tags"),
        spark.session.sql("SHOW COLUMNS IN cat.test.public.orders").collectAsList().stream()
            .map(row -> row.getString(0))
            .collect(Collectors.toList()));

    // Spark shows the properties; the omitted column cannot be named.
    List<String> properties =
        spark.session.sql("SHOW TBLPROPERTIES cat.test.public.orders").collectAsList().stream()
            .map(row -> row.getString(0) + "=" + row.getString(1))
            .collect(Collectors.toList());
    assertTrue(
        properties.contains(
            ConnectorTable.OMITTED_COLUMNS + "=area (geometry has no Analytics type)"),
        properties.toString());
    AnalysisException unknown =
        assertThrows(
            AnalysisException.class,
            () -> spark.session.sql("SELECT area FROM cat.test.public.orders"));
    assertTrue(unknown.getCondition().startsWith("UNRESOLVED_COLUMN"), unknown.getCondition());
  }

  @Test
  void anIncompleteTableHasTheColumnsThatWereRead() throws Exception {
    // Every item of events that can be missing is missing, including its one column's type.
    Table events = catalog.loadTable(table("test", "sales", "events"));
    @SuppressWarnings("deprecation")
    StructType schema = events.schema();
    assertEquals(DataTypes.createStructType(List.of()), schema);
    assertEquals(
        Map.of(
            ConnectorTable.TABLE_KIND, "partitioned table",
            ConnectorTable.COMPLETE, "false",
            ConnectorTable.OMITTED_COLUMNS, "payload (type not read)"),
        events.properties());
  }

  @Test
  void onlyATableThatDoesNotExistIsMissing() {
    Identifier missing = table("test", "public", "missing");
    assertThrows(NoSuchTableException.class, () -> catalog.loadTable(missing));
    assertFalse(catalog.tableExists(missing));
    AnalysisException notFound =
        assertThrows(
            AnalysisException.class,
            () -> spark.session.sql("SELECT * FROM cat.test.public.missing"));
    assertEquals("TABLE_OR_VIEW_NOT_FOUND", notFound.getCondition());

    // A table the credential may not read, or one the source may hide, may exist.
    Identifier secret = table("test", "public", "secret");
    SparkConnectorException denied =
        assertThrows(SparkConnectorException.class, () -> catalog.loadTable(secret));
    assertEquals(
        "ScalarDB Analytics may not read test.public.secret: the credential lacks the privilege",
        denied.getMessage());
    assertThrows(SparkConnectorException.class, () -> catalog.tableExists(secret));

    Identifier hidden = table("test", "public", "hidden");
    SparkConnectorException unknown =
        assertThrows(SparkConnectorException.class, () -> catalog.loadTable(hidden));
    assertEquals(
        "ScalarDB Analytics could not find test.public.hidden, and whether it exists is unknown:"
            + " the Data Source omits the tables that the credential may not read",
        unknown.getMessage());
    assertThrows(SparkConnectorException.class, () -> catalog.tableExists(hidden));
    assertThrows(
        SparkConnectorException.class,
        () -> spark.session.sql("SELECT * FROM cat.test.public.hidden"));
  }

  /** The test Connector resolves a table by its last name, so only that name is checked here. */
  @Test
  void namesAreMatchedExactly() {
    assertThrows(
        NoSuchTableException.class, () -> catalog.loadTable(table("test", "public", "ORDERS")));
  }

  /**
   * The test Connector plans no read of {@code orders}, so Spark's planning of a query of it fails
   * with the adapter's message rather than reading anything else.
   */
  @Test
  void aTableTheConnectorCannotReadFailsClearly() {
    // Spark builds a scan for DESCRIBE TABLE EXTENDED, to ask for statistics, but never plans it.
    assertTrue(
        spark.session.sql("DESCRIBE TABLE EXTENDED cat.test.public.orders").collectAsList().size()
            > 0);
    SparkConnectorException refused =
        assertThrows(
            SparkConnectorException.class,
            () -> spark.session.sql("SELECT id FROM cat.test.public.orders WHERE id > 1").collect());
    assertEquals(
        "ScalarDB Analytics could not plan a complete read of cat.test.public.orders in catalog"
            + " cat: the Connector left part of every request to a local plan or could not plan"
            + " it, and the Spark adapter does not run local plans yet",
        refused.getMessage());
  }

  @Test
  @SuppressWarnings("deprecation") // createTable with columns, which Spark 4.1 deprecates
  void theCatalogIsReadOnly() {
    Identifier orders = table("test", "public", "orders");
    String[] namespace = {"test", "public"};
    assertReadOnly(
        "create tables",
        () -> catalog.createTable(orders, new Column[0], new Transform[0], Map.of()));
    assertReadOnly("alter tables", () -> catalog.alterTable(orders));
    assertReadOnly("drop tables", () -> catalog.dropTable(orders));
    assertReadOnly("purge tables", () -> catalog.purgeTable(orders));
    assertReadOnly("rename tables", () -> catalog.renameTable(orders, orders));
    assertReadOnly("create namespaces", () -> catalog.createNamespace(namespace, Map.of()));
    assertReadOnly("alter namespaces", () -> catalog.alterNamespace(namespace));
    assertReadOnly("drop namespaces", () -> catalog.dropNamespace(namespace, false));

    // Through SQL, each DDL statement reaches the catalog, and writes are refused by the table.
    for (String sql :
        new String[] {
          "CREATE TABLE cat.test.public.created (id INT)",
          "DROP TABLE cat.test.public.orders",
          "ALTER TABLE cat.test.public.orders ADD COLUMN extra INT",
          "CREATE NAMESPACE cat.test.created",
          "DROP NAMESPACE cat.test.public",
        }) {
      Exception error = assertThrows(Exception.class, () -> spark.session.sql(sql));
      assertTrue(
          error instanceof UnsupportedOperationException
              && error.getMessage().startsWith("ScalarDB Analytics catalog cat is read-only"),
          sql + ": " + error);
    }
    assertThrows(
        AnalysisException.class,
        () -> spark.session.sql("INSERT INTO cat.test.public.orders VALUES (1)"));
  }

  private static void assertReadOnly(String what, Executable operation) {
    UnsupportedOperationException error =
        assertThrows(UnsupportedOperationException.class, operation);
    assertEquals(
        "ScalarDB Analytics catalog direct is read-only: it cannot " + what, error.getMessage());
  }
}
