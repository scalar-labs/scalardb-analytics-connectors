package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.AnalyticsType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ArrowColumnVector;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * The read stream's columns in Spark: the Arrow encoding a planned Analytics type arrives in, and
 * the {@link ColumnVector} that gives Spark its values as the Spark type of the adapter's mapping
 * ({@link SparkTypes}).
 *
 * <p>Spark's {@link ArrowColumnVector} reads most encodings as the mapped type. The others are read
 * by the column classes here:
 *
 * <ul>
 *   <li>unsigned integers, as the next wider signed type or, for 64 bits, a decimal;
 *   <li>decimals with a negative scale, as the same numbers with a scale of 0;
 *   <li>Decimal32 and Decimal64: Arrow Java (up to 18.3, the Arrow of Spark 4.0 and 4.1) imports
 *       them into its 128-bit decimal vector over their 32- or 64-bit data buffer, so that the
 *       vector's own accessors read the wrong bytes; the data buffer is read here at its real
 *       width;
 *   <li>times, as fixed-width text {@code HH:mm:ss.SSSSSS};
 *   <li>arrays, maps, and structs that hold any of these.
 * </ul>
 *
 * <p>The vectors belong to the stream's {@code VectorSchemaRoot}, which Arrow reloads with each
 * batch; the columns hold no state of their own, so they serve every batch of the stream.
 */
final class ArrowColumns {
  private static final String EXTENSION_NAME = "ARROW:extension:name";
  private static final long MICROS_PER_SECOND = 1_000_000L;

  private ArrowColumns() {}

  /**
   * The Arrow field a stream column of an Analytics type arrives as ("Types" in the type model).
   */
  static Field field(String name, AnalyticsType type, boolean nullable) {
    List<Field> children = new ArrayList<>();
    ArrowType arrow;
    String extension = null;
    switch (type.kind()) {
      case BOOLEAN:
        arrow = ArrowType.Bool.INSTANCE;
        break;
      case BYTE:
        arrow = new ArrowType.Int(8, true);
        break;
      case SMALL_INT:
        arrow = new ArrowType.Int(16, true);
        break;
      case INT:
        arrow = new ArrowType.Int(32, true);
        break;
      case BIG_INT:
        arrow = new ArrowType.Int(64, true);
        break;
      case UNSIGNED_BYTE:
        arrow = new ArrowType.Int(8, false);
        break;
      case UNSIGNED_SMALL_INT:
        arrow = new ArrowType.Int(16, false);
        break;
      case UNSIGNED_INT:
        arrow = new ArrowType.Int(32, false);
        break;
      case UNSIGNED_BIG_INT:
        arrow = new ArrowType.Int(64, false);
        break;
      case FLOAT:
        arrow = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
        break;
      case DOUBLE:
        arrow = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
        break;
      case DECIMAL:
        {
          AnalyticsType.DecimalType decimal = (AnalyticsType.DecimalType) type;
          // The narrowest Arrow decimal that holds the precision.
          int precision = decimal.precision();
          int width = precision <= 9 ? 32 : precision <= 18 ? 64 : precision <= 38 ? 128 : 256;
          arrow = new ArrowType.Decimal(precision, decimal.scale(), width);
          break;
        }
      case TEXT:
        arrow = ArrowType.Utf8.INSTANCE;
        break;
      case BLOB:
        arrow = ArrowType.Binary.INSTANCE;
        break;
      case DATE:
        arrow = new ArrowType.Date(DateUnit.DAY);
        break;
      case TIME:
        arrow = new ArrowType.Time(TimeUnit.MICROSECOND, 64);
        break;
      case TIMESTAMP:
        arrow = new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
        break;
      case TIMESTAMP_TZ:
        arrow = new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
        break;
      case DURATION:
        arrow = new ArrowType.Duration(TimeUnit.MICROSECOND);
        break;
      case INTERVAL:
        arrow = new ArrowType.Interval(IntervalUnit.MONTH_DAY_NANO);
        break;
      case ARRAY:
        {
          AnalyticsType.ArrayType array = (AnalyticsType.ArrayType) type;
          arrow = ArrowType.List.INSTANCE;
          children.add(field("item", array.elementType(), array.isElementNullable()));
          break;
        }
      case MAP:
        {
          AnalyticsType.MapType map = (AnalyticsType.MapType) type;
          arrow = new ArrowType.Map(false);
          children.add(
              new Field(
                  "entries",
                  FieldType.notNullable(ArrowType.Struct.INSTANCE),
                  List.of(
                      field("key", map.keyType(), false),
                      field("value", map.valueType(), map.isValueNullable()))));
          break;
        }
      case STRUCT:
        arrow = ArrowType.Struct.INSTANCE;
        for (AnalyticsType.Field child : ((AnalyticsType.StructType) type).fields()) {
          children.add(field(child.name(), child.type(), child.isNullable()));
        }
        break;
      case UUID:
        arrow = ArrowType.Utf8.INSTANCE;
        extension = "uuid";
        break;
      case JSON:
        arrow = ArrowType.Utf8.INSTANCE;
        extension = "json";
        break;
      case ENUM:
        arrow = ArrowType.Utf8.INSTANCE;
        extension = "enum";
        break;
      case TIME_WITH_TIME_ZONE:
        arrow = ArrowType.Utf8.INSTANCE;
        extension = "timetz";
        break;
      case YEAR:
        arrow = new ArrowType.Int(16, true);
        extension = "year";
        break;
      default:
        throw new IllegalArgumentException("unknown Analytics type kind " + type.kind());
    }
    Map<String, String> metadata =
        extension == null ? null : Map.of(EXTENSION_NAME, "scalardb.analytics." + extension);
    return new Field(name, new FieldType(nullable, arrow, null, metadata), children);
  }

  /**
   * Describes a field as the read checks it ("Unexpected types" in the type model): its name, its
   * storage type with its parameters, its nullability, its extension name, and the same of its
   * children, with the names of struct fields. The names Arrow gives list items and map entries are
   * not part of it, since they carry no meaning.
   */
  static String describe(Field field) {
    return field.getName() + ": " + describeType(field);
  }

  private static String describeType(Field field) {
    ArrowType type = field.getType();
    StringBuilder description = new StringBuilder();
    switch (type.getTypeID()) {
      case List:
        description.append("List<").append(describeType(field.getChildren().get(0))).append('>');
        break;
      case Map:
        {
          // The entries are a non-null struct of the key and the value.
          Field entries = field.getChildren().get(0);
          description
              .append("Map<")
              .append(entries.isNullable() ? "nullable entries " : "")
              .append(entries.getChildren().size() == 2 ? "" : "malformed ");
          List<String> parts = new ArrayList<>();
          for (Field child : entries.getChildren()) {
            parts.add(describeType(child));
          }
          description.append(String.join(", ", parts)).append('>');
          break;
        }
      case Struct:
        {
          List<String> parts = new ArrayList<>();
          for (Field child : field.getChildren()) {
            parts.add(describe(child));
          }
          description.append("Struct<").append(String.join(", ", parts)).append('>');
          break;
        }
      default:
        description.append(type);
    }
    if (field.getDictionary() != null) {
      description.append(" dictionary-encoded");
    }
    if (!field.isNullable()) {
      description.append(" not null");
    }
    String extension = field.getMetadata().get(EXTENSION_NAME);
    if (extension != null) {
      description.append(" extension ").append(extension);
    }
    return description.toString();
  }

  /**
   * Returns the Spark column of a stream column whose field matched the planned one, giving its
   * values as the Spark type of the planned Analytics type.
   */
  static ColumnVector of(ValueVector vector, DataType sparkType) {
    return readsNatively(vector.getField())
        ? new ArrowColumnVector(vector)
        : adapted(vector, sparkType);
  }

  /** Whether Spark's {@link ArrowColumnVector} reads the field's values as the mapped type. */
  private static boolean readsNatively(Field field) {
    ArrowType type = field.getType();
    switch (type.getTypeID()) {
      case Int:
        return ((ArrowType.Int) type).getIsSigned();
      case Decimal:
        {
          ArrowType.Decimal decimal = (ArrowType.Decimal) type;
          return decimal.getBitWidth() == 128 && decimal.getScale() >= 0;
        }
      case Time:
        return false;
      case List:
      case Map:
      case Struct:
        for (Field child : field.getChildren()) {
          if (!readsNatively(child)) {
            return false;
          }
        }
        return true;
      default:
        return true;
    }
  }

  private static ColumnVector adapted(ValueVector vector, DataType sparkType) {
    if (vector instanceof UInt1Vector
        || vector instanceof UInt2Vector
        || vector instanceof UInt4Vector
        || vector instanceof UInt8Vector) {
      return new UnsignedColumn(vector, sparkType);
    }
    if (vector.getField().getType() instanceof ArrowType.Decimal) {
      return new DecimalColumn((BaseFixedWidthVector) vector, sparkType);
    }
    if (vector instanceof TimeMicroVector) {
      return new TimeColumn((TimeMicroVector) vector, sparkType);
    }
    if (vector instanceof MapVector) {
      MapVector map = (MapVector) vector;
      StructVector entries = (StructVector) map.getDataVector();
      MapType type = (MapType) sparkType;
      return new MapColumn(
          map,
          type,
          of(entries.getChildByOrdinal(0), type.keyType()),
          of(entries.getChildByOrdinal(1), type.valueType()));
    }
    if (vector instanceof ListVector) {
      ListVector list = (ListVector) vector;
      return new ListColumn(
          list, sparkType, of(list.getDataVector(), ((ArrayType) sparkType).elementType()));
    }
    if (vector instanceof StructVector) {
      StructVector struct = (StructVector) vector;
      StructType type = (StructType) sparkType;
      ColumnVector[] children = new ColumnVector[type.fields().length];
      for (int i = 0; i < children.length; i++) {
        children[i] = of(struct.getChildByOrdinal(i), type.fields()[i].dataType());
      }
      return new StructColumn(struct, type, children);
    }
    throw new IllegalArgumentException(
        "the Spark adapter cannot read Arrow " + vector.getField().getType());
  }

  /**
   * A column the adapter reads itself. Its nulls are the Arrow vector's; it reads only what its
   * Spark type needs, and refuses the other accessors. An accessor that returns an object returns
   * null for a null slot, as {@link ColumnVector} requires.
   */
  private abstract static class AdaptedColumn extends ColumnVector {
    final ValueVector arrow;

    AdaptedColumn(ValueVector arrow, DataType type) {
      super(type);
      this.arrow = arrow;
    }

    /** The vector belongs to the stream's root, which the reader closes. */
    @Override
    public void close() {}

    @Override
    public boolean hasNull() {
      return arrow.getNullCount() > 0;
    }

    @Override
    public int numNulls() {
      return arrow.getNullCount();
    }

    @Override
    public boolean isNullAt(int rowId) {
      return arrow.isNull(rowId);
    }

    UnsupportedOperationException unsupported() {
      return new UnsupportedOperationException(
          "a " + type.simpleString() + " column of the Spark adapter has no such accessor");
    }

    @Override
    public boolean getBoolean(int rowId) {
      throw unsupported();
    }

    @Override
    public byte getByte(int rowId) {
      throw unsupported();
    }

    @Override
    public short getShort(int rowId) {
      throw unsupported();
    }

    @Override
    public int getInt(int rowId) {
      throw unsupported();
    }

    @Override
    public long getLong(int rowId) {
      throw unsupported();
    }

    @Override
    public float getFloat(int rowId) {
      throw unsupported();
    }

    @Override
    public double getDouble(int rowId) {
      throw unsupported();
    }

    @Override
    public ColumnarArray getArray(int rowId) {
      throw unsupported();
    }

    @Override
    public ColumnarMap getMap(int rowId) {
      throw unsupported();
    }

    @Override
    public org.apache.spark.sql.types.Decimal getDecimal(int rowId, int precision, int scale) {
      throw unsupported();
    }

    @Override
    public UTF8String getUTF8String(int rowId) {
      throw unsupported();
    }

    @Override
    public byte[] getBinary(int rowId) {
      throw unsupported();
    }

    @Override
    public ColumnVector getChild(int ordinal) {
      throw unsupported();
    }
  }

  /**
   * An unsigned integer as the next wider signed type, or as Decimal(20, 0) for 64 bits; only the
   * accessor of that type reads it.
   */
  private static final class UnsignedColumn extends AdaptedColumn {
    private final int bits;

    UnsignedColumn(ValueVector arrow, DataType type) {
      super(arrow, type);
      this.bits = ((ArrowType.Int) arrow.getField().getType()).getBitWidth();
    }

    // The data buffer is read when asked: Arrow replaces it with each batch.
    private ArrowBuf data(int expectedBits) {
      if (bits != expectedBits) {
        throw unsupported();
      }
      return ((BaseFixedWidthVector) arrow).getDataBuffer();
    }

    @Override
    public short getShort(int rowId) {
      return (short) Byte.toUnsignedInt(data(8).getByte(rowId));
    }

    @Override
    public int getInt(int rowId) {
      return Short.toUnsignedInt(data(16).getShort(2L * rowId));
    }

    @Override
    public long getLong(int rowId) {
      return Integer.toUnsignedLong(data(32).getInt(4L * rowId));
    }

    @Override
    public org.apache.spark.sql.types.Decimal getDecimal(int rowId, int precision, int scale) {
      if (arrow.isNull(rowId)) {
        return null;
      }
      long value = data(64).getLong(8L * rowId);
      return value >= 0
          ? org.apache.spark.sql.types.Decimal.apply(value, precision, scale)
          : org.apache.spark.sql.types.Decimal.apply(
              new BigDecimal(new BigInteger(Long.toUnsignedString(value))), precision, scale);
    }
  }

  /**
   * A decimal the adapter reads from its data buffer at its real width: Decimal32 and Decimal64,
   * which Arrow Java's vector misreads, and a negative scale, which Spark's type of the column
   * replaces with a scale of 0.
   */
  private static final class DecimalColumn extends AdaptedColumn {
    private final int width;
    private final int arrowScale;

    DecimalColumn(BaseFixedWidthVector arrow, DataType type) {
      super(arrow, type);
      ArrowType.Decimal decimal = (ArrowType.Decimal) arrow.getField().getType();
      this.width = decimal.getBitWidth() / 8;
      this.arrowScale = decimal.getScale();
    }

    @Override
    public org.apache.spark.sql.types.Decimal getDecimal(int rowId, int precision, int scale) {
      if (arrow.isNull(rowId)) {
        return null;
      }
      ArrowBuf data = ((BaseFixedWidthVector) arrow).getDataBuffer();
      long offset = (long) width * rowId;
      if (width <= 8 && arrowScale == scale) {
        long unscaled = width == 4 ? data.getInt(offset) : data.getLong(offset);
        return org.apache.spark.sql.types.Decimal.apply(unscaled, precision, scale);
      }
      BigInteger unscaled;
      if (width == 4) {
        unscaled = BigInteger.valueOf(data.getInt(offset));
      } else if (width == 8) {
        unscaled = BigInteger.valueOf(data.getLong(offset));
      } else {
        // Little-endian two's complement.
        byte[] bytes = new byte[width];
        data.getBytes(offset, bytes);
        for (int i = 0; i < width / 2; i++) {
          byte swap = bytes[i];
          bytes[i] = bytes[width - 1 - i];
          bytes[width - 1 - i] = swap;
        }
        unscaled = new BigInteger(bytes);
      }
      return org.apache.spark.sql.types.Decimal.apply(
          new BigDecimal(unscaled, arrowScale).setScale(scale), precision, scale);
    }
  }

  /** A time of day as text {@code HH:mm:ss.SSSSSS}, whose order is the times' order. */
  private static final class TimeColumn extends AdaptedColumn {
    TimeColumn(TimeMicroVector arrow, DataType type) {
      super(arrow, type);
    }

    @Override
    public UTF8String getUTF8String(int rowId) {
      if (arrow.isNull(rowId)) {
        return null;
      }
      return UTF8String.fromString(format(((TimeMicroVector) arrow).get(rowId)));
    }
  }

  /** Writes microseconds since midnight as {@code HH:mm:ss.SSSSSS}. */
  static String format(long micros) {
    long seconds = Math.floorDiv(micros, MICROS_PER_SECOND);
    long fraction = Math.floorMod(micros, MICROS_PER_SECOND);
    byte[] text = new byte[15];
    put(text, 0, 2, seconds / 3600);
    text[2] = ':';
    put(text, 3, 2, seconds / 60 % 60);
    text[5] = ':';
    put(text, 6, 2, seconds % 60);
    text[8] = '.';
    put(text, 9, 6, fraction);
    return new String(text, StandardCharsets.US_ASCII);
  }

  private static void put(byte[] text, int start, int digits, long value) {
    for (int i = start + digits - 1; i >= start; i--) {
      text[i] = (byte) ('0' + value % 10);
      value /= 10;
    }
  }

  /** An array whose elements need a column of the adapter. */
  private static final class ListColumn extends AdaptedColumn {
    private final ColumnVector elements;

    ListColumn(ListVector arrow, DataType type, ColumnVector elements) {
      super(arrow, type);
      this.elements = elements;
    }

    @Override
    public ColumnarArray getArray(int rowId) {
      if (arrow.isNull(rowId)) {
        return null;
      }
      ArrowBuf offsets = ((ListVector) arrow).getOffsetBuffer();
      int start = offsets.getInt(4L * rowId);
      return new ColumnarArray(elements, start, offsets.getInt(4L * (rowId + 1)) - start);
    }
  }

  /** A map whose keys or values need a column of the adapter. */
  private static final class MapColumn extends AdaptedColumn {
    private final ColumnVector keys;
    private final ColumnVector values;

    MapColumn(MapVector arrow, DataType type, ColumnVector keys, ColumnVector values) {
      super(arrow, type);
      this.keys = keys;
      this.values = values;
    }

    @Override
    public ColumnarMap getMap(int rowId) {
      if (arrow.isNull(rowId)) {
        return null;
      }
      ArrowBuf offsets = ((MapVector) arrow).getOffsetBuffer();
      int start = offsets.getInt(4L * rowId);
      return new ColumnarMap(keys, values, start, offsets.getInt(4L * (rowId + 1)) - start);
    }
  }

  /** A struct with a field that needs a column of the adapter. */
  private static final class StructColumn extends AdaptedColumn {
    private final ColumnVector[] children;

    StructColumn(StructVector arrow, DataType type, ColumnVector[] children) {
      super(arrow, type);
      this.children = children;
    }

    @Override
    public ColumnVector getChild(int ordinal) {
      return children[ordinal];
    }
  }
}
