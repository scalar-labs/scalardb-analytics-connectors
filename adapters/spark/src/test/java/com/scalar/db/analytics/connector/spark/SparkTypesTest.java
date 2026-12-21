package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.MetadataValues.array;
import static com.scalar.db.analytics.connector.MetadataValues.column;
import static com.scalar.db.analytics.connector.MetadataValues.decimal;
import static com.scalar.db.analytics.connector.MetadataValues.enumeration;
import static com.scalar.db.analytics.connector.MetadataValues.field;
import static com.scalar.db.analytics.connector.MetadataValues.map;
import static com.scalar.db.analytics.connector.MetadataValues.struct;
import static com.scalar.db.analytics.connector.MetadataValues.table;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.scalar.db.analytics.connector.AnalyticsType;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DayTimeIntervalType;
import org.junit.jupiter.api.Test;

/**
 * The type mapping for parameters the test Connector's fixtures lack; {@code CatalogTablesTest}
 * checks a column of every Analytics type kind through the catalog.
 */
class SparkTypesTest {
  private static Optional<DataType> spark(DataType type) {
    return Optional.of(type);
  }

  @Test
  void everyKindWithoutParametersHasASparkType() {
    Map<AnalyticsType.Kind, DataType> expected =
        Map.ofEntries(
            Map.entry(AnalyticsType.Kind.BOOLEAN, DataTypes.BooleanType),
            Map.entry(AnalyticsType.Kind.BYTE, DataTypes.ByteType),
            Map.entry(AnalyticsType.Kind.SMALL_INT, DataTypes.ShortType),
            Map.entry(AnalyticsType.Kind.INT, DataTypes.IntegerType),
            Map.entry(AnalyticsType.Kind.BIG_INT, DataTypes.LongType),
            Map.entry(AnalyticsType.Kind.UNSIGNED_BYTE, DataTypes.ShortType),
            Map.entry(AnalyticsType.Kind.UNSIGNED_SMALL_INT, DataTypes.IntegerType),
            Map.entry(AnalyticsType.Kind.UNSIGNED_INT, DataTypes.LongType),
            Map.entry(AnalyticsType.Kind.UNSIGNED_BIG_INT, DataTypes.createDecimalType(20, 0)),
            Map.entry(AnalyticsType.Kind.FLOAT, DataTypes.FloatType),
            Map.entry(AnalyticsType.Kind.DOUBLE, DataTypes.DoubleType),
            Map.entry(AnalyticsType.Kind.TEXT, DataTypes.StringType),
            Map.entry(AnalyticsType.Kind.BLOB, DataTypes.BinaryType),
            Map.entry(AnalyticsType.Kind.DATE, DataTypes.DateType),
            Map.entry(AnalyticsType.Kind.TIME, DataTypes.StringType),
            Map.entry(AnalyticsType.Kind.TIMESTAMP, DataTypes.TimestampNTZType),
            Map.entry(AnalyticsType.Kind.TIMESTAMP_TZ, DataTypes.TimestampType),
            Map.entry(
                AnalyticsType.Kind.DURATION,
                DataTypes.createDayTimeIntervalType(
                    DayTimeIntervalType.DAY(), DayTimeIntervalType.SECOND())),
            Map.entry(AnalyticsType.Kind.INTERVAL, DataTypes.CalendarIntervalType),
            Map.entry(AnalyticsType.Kind.UUID, DataTypes.StringType),
            Map.entry(AnalyticsType.Kind.JSON, DataTypes.StringType),
            Map.entry(AnalyticsType.Kind.YEAR, DataTypes.ShortType),
            Map.entry(AnalyticsType.Kind.TIME_WITH_TIME_ZONE, DataTypes.StringType));
    EnumSet<AnalyticsType.Kind> simple = EnumSet.noneOf(AnalyticsType.Kind.class);
    for (AnalyticsType.Kind kind : AnalyticsType.Kind.values()) {
      if (!kind.hasParameters()) {
        simple.add(kind);
        assertEquals(spark(expected.get(kind)), SparkTypes.of(AnalyticsType.of(kind)), kind.name());
      }
    }
    assertEquals(expected.keySet(), simple);
  }

  @Test
  void decimalsKeepTheirValuesWithinSparksPrecision() {
    assertEquals(spark(DataTypes.createDecimalType(1, 0)), SparkTypes.of(decimal(1, 0)));
    assertEquals(spark(DataTypes.createDecimalType(38, 38)), SparkTypes.of(decimal(38, 38)));
    assertEquals(spark(DataTypes.createDecimalType(38, 2)), SparkTypes.of(decimal(38, 2)));
    // A negative scale becomes 0 with as many more digits: Decimal(10, -2) holds 12-digit integers.
    assertEquals(spark(DataTypes.createDecimalType(12, 0)), SparkTypes.of(decimal(10, -2)));
    assertEquals(spark(DataTypes.createDecimalType(38, 0)), SparkTypes.of(decimal(36, -2)));
    // More digits than a Spark decimal holds.
    assertEquals(Optional.empty(), SparkTypes.of(decimal(39, 0)));
    assertEquals(Optional.empty(), SparkTypes.of(decimal(76, 10)));
    assertEquals(Optional.empty(), SparkTypes.of(decimal(37, -2)));
  }

  @Test
  void nestedTypesKeepNullabilityAndFailWithTheirParts() {
    assertEquals(
        spark(DataTypes.createArrayType(DataTypes.IntegerType, false)),
        SparkTypes.of(array(AnalyticsType.INT, false)));
    assertEquals(
        spark(DataTypes.createMapType(DataTypes.StringType, DataTypes.DateType, false)),
        SparkTypes.of(map(enumeration("a", "b"), AnalyticsType.DATE, false)));
    assertEquals(
        spark(
            DataTypes.createStructType(
                List.of(
                    DataTypes.createStructField("a", DataTypes.LongType, false),
                    DataTypes.createStructField(
                        "b",
                        DataTypes.createArrayType(DataTypes.createDecimalType(12, 0), true),
                        true)))),
        SparkTypes.of(
            struct(
                field("a", AnalyticsType.BIG_INT, false),
                field("b", array(decimal(10, -2), true), true))));
    // A part without a Spark type leaves the whole type without one.
    assertEquals(Optional.empty(), SparkTypes.of(array(decimal(50, 2), true)));
    assertEquals(Optional.empty(), SparkTypes.of(map(decimal(50, 2), AnalyticsType.INT, true)));
    assertEquals(Optional.empty(), SparkTypes.of(map(AnalyticsType.INT, decimal(50, 2), true)));
    assertEquals(
        Optional.empty(),
        SparkTypes.of(
            struct(field("a", AnalyticsType.INT, true), field("b", decimal(50, 2), true))));
  }

  @Test
  void aColumnWithoutASparkTypeIsLeftOutAndNamed() {
    ConnectorTable table =
        new ConnectorTable(
            null,
            "cat.test.public.wide",
            table(
                List.of("test", "public", "wide"),
                column("id", 1, AnalyticsType.BIG_INT),
                column("wide", 2, decimal(50, 2)),
                column("nested", 3, array(decimal(50, 2), true))));
    assertEquals(
        DataTypes.createStructType(
            List.of(DataTypes.createStructField("id", DataTypes.LongType, true))),
        table.schema());
    assertEquals(
        "wide (DECIMAL(50, 2) has no Spark type), nested (ARRAY<DECIMAL(50, 2)> has no Spark type)",
        table.properties().get(ConnectorTable.OMITTED_COLUMNS));
  }
}
