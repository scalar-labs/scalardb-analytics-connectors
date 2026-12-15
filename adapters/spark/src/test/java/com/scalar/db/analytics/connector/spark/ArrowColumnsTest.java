package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.MetadataValues.array;
import static com.scalar.db.analytics.connector.MetadataValues.decimal;
import static com.scalar.db.analytics.connector.MetadataValues.field;
import static com.scalar.db.analytics.connector.MetadataValues.map;
import static com.scalar.db.analytics.connector.MetadataValues.struct;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.AnalyticsType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVectorHelper;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.impl.UnionMapWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The stream's columns as Spark reads them, for values the test Connector's reads do not hold:
 * extremes, negative numbers, several rows, and nested values that need a conversion. Vectors are
 * built as Arrow Java's C Data import leaves them.
 */
class ArrowColumnsTest {
  private final BufferAllocator allocator = new RootAllocator();

  @AfterEach
  void close() {
    // Fails if a test left a buffer.
    allocator.close();
  }

  private static DataType sparkType(AnalyticsType type) {
    return SparkTypes.of(type).orElseThrow();
  }

  /**
   * A decimal vector as Arrow Java imports a Decimal32 or Decimal64 column: its 128-bit vector over
   * values of {@code width} bytes each; null where {@code unscaled} is null.
   */
  private DecimalVector narrowDecimal(int precision, int scale, int width, Long... unscaled) {
    Field field =
        new Field(
            "d", FieldType.nullable(new ArrowType.Decimal(precision, scale, width * 8)), null);
    DecimalVector vector = (DecimalVector) field.createVector(allocator);
    vector.allocateNew(unscaled.length);
    for (int i = 0; i < unscaled.length; i++) {
      if (unscaled[i] != null) {
        if (width == 4) {
          vector.getDataBuffer().setInt(4L * i, unscaled[i].intValue());
        } else {
          vector.getDataBuffer().setLong(8L * i, unscaled[i]);
        }
        BitVectorHelper.setBit(vector.getValidityBuffer(), i);
      }
    }
    vector.setValueCount(unscaled.length);
    return vector;
  }

  @Test
  void narrowDecimalsAreReadAtTheirWidth() {
    try (DecimalVector d32 = narrowDecimal(9, 2, 4, 1050L, -1050L, null, 999_999_999L, -1L)) {
      ColumnVector column = ArrowColumns.of(d32, sparkType(decimal(9, 2)));
      assertFalse(column instanceof ArrowColumnVector);
      assertEquals(new BigDecimal("10.50"), column.getDecimal(0, 9, 2).toJavaBigDecimal());
      assertEquals(new BigDecimal("-10.50"), column.getDecimal(1, 9, 2).toJavaBigDecimal());
      assertTrue(column.isNullAt(2));
      assertEquals(new BigDecimal("9999999.99"), column.getDecimal(3, 9, 2).toJavaBigDecimal());
      assertEquals(new BigDecimal("-0.01"), column.getDecimal(4, 9, 2).toJavaBigDecimal());
      assertEquals(1, column.numNulls());
      // Arrow Java's own accessor reads 16 bytes from 4-byte values: what the column avoids.
      assertNotEquals(new BigDecimal("-10.50"), d32.getObject(1));
    }
    try (DecimalVector d64 =
        narrowDecimal(18, 4, 8, 999_999_999_999_999_999L, -999_999_999_999_999_999L, 0L)) {
      ColumnVector column = ArrowColumns.of(d64, sparkType(decimal(18, 4)));
      assertEquals(
          new BigDecimal("99999999999999.9999"), column.getDecimal(0, 18, 4).toJavaBigDecimal());
      assertEquals(
          new BigDecimal("-99999999999999.9999"), column.getDecimal(1, 18, 4).toJavaBigDecimal());
      assertEquals(BigDecimal.ZERO.setScale(4), column.getDecimal(2, 18, 4).toJavaBigDecimal());
    }
  }

  @Test
  void negativeScalesBecomeIntegers() {
    // Decimal(10, -2) holds integers of up to 12 digits, multiples of 100.
    try (DecimalVector neg = narrowDecimal(10, -2, 8, 1050L, -9_999_999_999L)) {
      DataType type = sparkType(decimal(10, -2));
      assertEquals(DataTypes.createDecimalType(12, 0), type);
      ColumnVector column = ArrowColumns.of(neg, type);
      assertEquals(new BigDecimal("105000"), column.getDecimal(0, 12, 0).toJavaBigDecimal());
      assertEquals(new BigDecimal("-999999999900"), column.getDecimal(1, 12, 0).toJavaBigDecimal());
    }
    Field field = new Field("w", FieldType.nullable(new ArrowType.Decimal(30, -5, 128)), null);
    try (DecimalVector wide = (DecimalVector) field.createVector(allocator)) {
      wide.allocateNew(1);
      wide.set(0, new BigDecimal(new BigInteger("-123456789012345678901234567890"), -5));
      wide.setValueCount(1);
      ColumnVector column = ArrowColumns.of(wide, sparkType(decimal(30, -5)));
      assertEquals(
          new BigDecimal("-12345678901234567890123456789000000"),
          column.getDecimal(0, 35, 0).toJavaBigDecimal());
    }
  }

  @Test
  void decimalsOf128BitsWithAScaleAreSparksOwn() {
    Field field = new Field("d", FieldType.nullable(new ArrowType.Decimal(38, 2, 128)), null);
    try (DecimalVector vector = (DecimalVector) field.createVector(allocator)) {
      vector.allocateNew(1);
      vector.set(0, new BigDecimal("-10.50"));
      vector.setValueCount(1);
      ColumnVector column = ArrowColumns.of(vector, sparkType(decimal(38, 2)));
      assertInstanceOf(ArrowColumnVector.class, column);
      assertEquals(new BigDecimal("-10.50"), column.getDecimal(0, 38, 2).toJavaBigDecimal());
    }
  }

  @Test
  void unsignedIntegersAreWidened() {
    try (UInt1Vector u8 = new UInt1Vector("u8", allocator);
        UInt2Vector u16 = new UInt2Vector("u16", allocator);
        UInt4Vector u32 = new UInt4Vector("u32", allocator);
        UInt8Vector u64 = new UInt8Vector("u64", allocator)) {
      u8.setSafe(0, 0xff);
      u8.setSafe(1, 7);
      u8.setNull(2);
      u8.setValueCount(3);
      u16.setSafe(0, 0xffff);
      u16.setValueCount(1);
      u32.setSafe(0, -1);
      u32.setValueCount(1);
      u64.setSafe(0, -1L);
      u64.setSafe(1, 42L);
      u64.setValueCount(2);

      ColumnVector c8 = ArrowColumns.of(u8, sparkType(AnalyticsType.UNSIGNED_BYTE));
      assertEquals(255, c8.getShort(0));
      assertEquals(7, c8.getShort(1));
      assertTrue(c8.isNullAt(2));
      assertTrue(c8.hasNull());
      assertEquals(
          65535, ArrowColumns.of(u16, sparkType(AnalyticsType.UNSIGNED_SMALL_INT)).getInt(0));
      assertEquals(
          4_294_967_295L, ArrowColumns.of(u32, sparkType(AnalyticsType.UNSIGNED_INT)).getLong(0));
      ColumnVector c64 = ArrowColumns.of(u64, sparkType(AnalyticsType.UNSIGNED_BIG_INT));
      assertEquals(
          new BigDecimal("18446744073709551615"), c64.getDecimal(0, 20, 0).toJavaBigDecimal());
      assertEquals(Decimal.apply(42), c64.getDecimal(1, 20, 0));
      // An accessor its type does not have is refused, not answered with another type's value.
      assertThrows(UnsupportedOperationException.class, () -> c8.getInt(0));
    }
  }

  @Test
  void timesAreFixedWidthText() {
    assertEquals("00:00:00.000000", ArrowColumns.format(0));
    assertEquals("10:20:30.123456", ArrowColumns.format(37_230_123_456L));
    assertEquals("23:59:59.999999", ArrowColumns.format(86_399_999_999L));
    try (TimeMicroVector times = new TimeMicroVector("t", allocator)) {
      times.setSafe(0, 37_230_123_456L);
      times.setNull(1);
      times.setValueCount(2);
      ColumnVector column = ArrowColumns.of(times, DataTypes.StringType);
      assertEquals("10:20:30.123456", column.getUTF8String(0).toString());
      assertTrue(column.isNullAt(1));
    }
  }

  @Test
  void nestedValuesAreConvertedInside() {
    // ARRAY<TIME>
    try (ListVector list = ListVector.empty("arr", allocator)) {
      list.addOrGetVector(FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)));
      TimeMicroVector times = (TimeMicroVector) list.getDataVector();
      list.startNewValue(0);
      times.setSafe(0, 0L);
      times.setSafe(1, 37_230_123_456L);
      list.endValue(0, 2);
      list.setNull(1);
      list.startNewValue(2);
      list.endValue(2, 0);
      list.setValueCount(3);
      ColumnVector column = ArrowColumns.of(list, sparkType(array(AnalyticsType.TIME, true)));
      assertFalse(column instanceof ArrowColumnVector);
      ColumnarArray first = column.getArray(0);
      assertEquals(2, first.numElements());
      assertEquals("10:20:30.123456", first.getUTF8String(1).toString());
      assertTrue(column.isNullAt(1));
      assertEquals(0, column.getArray(2).numElements());
    }
    // STRUCT<u UNSIGNED_BYTE, i INT>
    try (StructVector struct = StructVector.empty("st", allocator)) {
      UInt1Vector u =
          struct.addOrGet("u", FieldType.nullable(new ArrowType.Int(8, false)), UInt1Vector.class);
      IntVector i =
          struct.addOrGet("i", FieldType.nullable(new ArrowType.Int(32, true)), IntVector.class);
      u.setSafe(0, 200);
      i.setSafe(0, -3);
      struct.setIndexDefined(0);
      u.setNull(1);
      i.setNull(1);
      struct.setNull(1);
      struct.setValueCount(2);
      u.setValueCount(2);
      i.setValueCount(2);
      ColumnVector column =
          ArrowColumns.of(
              struct,
              sparkType(
                  struct(
                      field("u", AnalyticsType.UNSIGNED_BYTE, true),
                      field("i", AnalyticsType.INT, true))));
      assertEquals(200, column.getChild(0).getShort(0));
      assertEquals(-3, column.getChild(1).getInt(0));
      assertTrue(column.isNullAt(1));
    }
    // MAP<INT, UNSIGNED_INT>
    try (MapVector map = MapVector.empty("m", allocator, false)) {
      UnionMapWriter writer = map.getWriter();
      writer.setPosition(0);
      writer.startMap();
      writer.startEntry();
      writer.key().integer().writeInt(1);
      writer.value().uInt4().writeUInt4(-1);
      writer.endEntry();
      writer.endMap();
      writer.setValueCount(1);
      ColumnVector column =
          ArrowColumns.of(map, sparkType(map(AnalyticsType.INT, AnalyticsType.UNSIGNED_INT, true)));
      ColumnarMap entries = column.getMap(0);
      assertEquals(1, entries.numElements());
      assertEquals(1, entries.keyArray().getInt(0));
      assertEquals(4_294_967_295L, entries.valueArray().getLong(0));
    }
  }

  @Test
  void aFieldIsDescribedWithWhatTheReadChecks() {
    assertEquals(
        "d: Decimal(9, 2, 32)",
        ArrowColumns.describe(ArrowColumns.field("d", decimal(9, 2), true)));
    assertEquals(
        "u: Utf8 not null extension scalardb.analytics.uuid",
        ArrowColumns.describe(ArrowColumns.field("u", AnalyticsType.UUID, false)));
    assertEquals(
        "m: Map<Utf8 not null, Int(64, true)>",
        ArrowColumns.describe(
            ArrowColumns.field("m", map(AnalyticsType.TEXT, AnalyticsType.BIG_INT, true), true)));
    assertEquals(
        "s: Struct<f: List<Time(MICROSECOND, 64) not null>> not null",
        ArrowColumns.describe(
            ArrowColumns.field(
                "s", struct(field("f", array(AnalyticsType.TIME, false), true)), false)));
    // Item and entry names carry no meaning; struct field names do.
    Field renamedItem =
        new Field(
            "a",
            FieldType.nullable(ArrowType.List.INSTANCE),
            List.of(new Field("element", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)));
    assertEquals(
        ArrowColumns.describe(ArrowColumns.field("a", array(AnalyticsType.TEXT, true), true)),
        ArrowColumns.describe(renamedItem));
    assertNotEquals(
        ArrowColumns.describe(
            ArrowColumns.field("s", struct(field("f", AnalyticsType.INT, true)), true)),
        ArrowColumns.describe(
            ArrowColumns.field("s", struct(field("g", AnalyticsType.INT, true)), true)));
  }

  /**
   * A null slot reads as null from the accessors that return objects, as Spark's {@code
   * ColumnVector} requires and its {@link ArrowColumnVector} does: not as the bytes under it.
   */
  @Test
  void nullSlotsReadAsNull() {
    try (DecimalVector d32 = narrowDecimal(9, 2, 4, 1050L, null);
        UInt8Vector u64 = new UInt8Vector("u64", allocator);
        TimeMicroVector times = new TimeMicroVector("t", allocator);
        ListVector list = ListVector.empty("arr", allocator);
        MapVector map = MapVector.empty("m", allocator, false)) {
      // Bytes under the null slot that are not a valid value.
      d32.getDataBuffer().setInt(4, -1);
      assertEquals(null, ArrowColumns.of(d32, sparkType(decimal(9, 2))).getDecimal(1, 9, 2));
      u64.setSafe(0, -1L);
      u64.setNull(0);
      u64.setValueCount(1);
      assertEquals(
          null,
          ArrowColumns.of(u64, sparkType(AnalyticsType.UNSIGNED_BIG_INT)).getDecimal(0, 20, 0));
      times.setNull(0);
      times.setValueCount(1);
      assertEquals(null, ArrowColumns.of(times, DataTypes.StringType).getUTF8String(0));
      list.addOrGetVector(FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)));
      list.setNull(0);
      list.setValueCount(1);
      assertEquals(
          null, ArrowColumns.of(list, sparkType(array(AnalyticsType.TIME, true))).getArray(0));
      UnionMapWriter writer = map.getWriter();
      writer.setPosition(0);
      writer.startMap();
      writer.startEntry();
      writer.key().integer().writeInt(1);
      writer.value().uInt4().writeUInt4(-1);
      writer.endEntry();
      writer.endMap();
      writer.setValueCount(2);
      map.setNull(1);
      assertEquals(
          null,
          ArrowColumns.of(map, sparkType(map(AnalyticsType.INT, AnalyticsType.UNSIGNED_INT, true)))
              .getMap(1));
    }
  }
}
