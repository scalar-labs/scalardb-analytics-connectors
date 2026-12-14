package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.AnalyticsType;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DayTimeIntervalType;
import org.apache.spark.sql.types.StructField;

/**
 * The adapter's mapping from Analytics types to Spark types, which the README's "Type mapping"
 * table records with the loss of each mapping.
 *
 * <p>The mapping is the same on every Spark line, since the lines share their sources: Spark 4.1's
 * {@code TimeType} does not exist in 4.0.
 */
final class SparkTypes {
  /** The most digits a Spark decimal holds. */
  private static final int MAX_DECIMAL_PRECISION = 38;

  /** The digits of the largest UnsignedBigInt, 18446744073709551615. */
  private static final int UNSIGNED_BIG_INT_DIGITS = 20;

  private SparkTypes() {}

  /**
   * Returns the Spark type of an Analytics type, or empty when Spark has none: a decimal of more
   * digits than Spark holds, or a nested type with such a decimal inside.
   */
  static Optional<DataType> of(AnalyticsType type) {
    switch (type.kind()) {
      case BOOLEAN:
        return Optional.of(DataTypes.BooleanType);
      case BYTE:
        return Optional.of(DataTypes.ByteType);
      case SMALL_INT:
        return Optional.of(DataTypes.ShortType);
      case INT:
        return Optional.of(DataTypes.IntegerType);
      case BIG_INT:
        return Optional.of(DataTypes.LongType);
      // Spark has no unsigned integers: the next wider signed type holds every value.
      case UNSIGNED_BYTE:
        return Optional.of(DataTypes.ShortType);
      case UNSIGNED_SMALL_INT:
        return Optional.of(DataTypes.IntegerType);
      case UNSIGNED_INT:
        return Optional.of(DataTypes.LongType);
      case UNSIGNED_BIG_INT:
        return Optional.of(DataTypes.createDecimalType(UNSIGNED_BIG_INT_DIGITS, 0));
      case FLOAT:
        return Optional.of(DataTypes.FloatType);
      case DOUBLE:
        return Optional.of(DataTypes.DoubleType);
      case DECIMAL:
        return decimal((AnalyticsType.DecimalType) type);
      case TEXT:
        return Optional.of(DataTypes.StringType);
      case BLOB:
        return Optional.of(DataTypes.BinaryType);
      case DATE:
        return Optional.of(DataTypes.DateType);
      // Spark 4.0 has no time of day; the value is fixed-width text, HH:mm:ss.SSSSSS, which
      // orders as the times do.
      case TIME:
        return Optional.of(DataTypes.StringType);
      case TIMESTAMP:
        return Optional.of(DataTypes.TimestampNTZType);
      case TIMESTAMP_TZ:
        return Optional.of(DataTypes.TimestampType);
      // Microseconds in a long, as Spark reads an Arrow duration.
      case DURATION:
        return Optional.of(
            DataTypes.createDayTimeIntervalType(
                DayTimeIntervalType.DAY(), DayTimeIntervalType.SECOND()));
      // Months, days, and microseconds; the nanoseconds below a microsecond are truncated.
      case INTERVAL:
        return Optional.of(DataTypes.CalendarIntervalType);
      case ARRAY:
        {
          AnalyticsType.ArrayType array = (AnalyticsType.ArrayType) type;
          return of(array.elementType())
              .map(element -> DataTypes.createArrayType(element, array.isElementNullable()));
        }
      case MAP:
        {
          AnalyticsType.MapType map = (AnalyticsType.MapType) type;
          Optional<DataType> key = of(map.keyType());
          Optional<DataType> value = of(map.valueType());
          if (key.isEmpty() || value.isEmpty()) {
            return Optional.empty();
          }
          return Optional.of(
              DataTypes.createMapType(key.get(), value.get(), map.isValueNullable()));
        }
      case STRUCT:
        {
          List<StructField> fields = new ArrayList<>();
          for (AnalyticsType.Field field : ((AnalyticsType.StructType) type).fields()) {
            Optional<DataType> fieldType = of(field.type());
            if (fieldType.isEmpty()) {
              return Optional.empty();
            }
            fields.add(
                DataTypes.createStructField(field.name(), fieldType.get(), field.isNullable()));
          }
          return Optional.of(DataTypes.createStructType(fields));
        }
      // The meaning of each is lost, and its text is kept.
      case UUID:
      case JSON:
      case ENUM:
      case TIME_WITH_TIME_ZONE:
        return Optional.of(DataTypes.StringType);
      case YEAR:
        return Optional.of(DataTypes.ShortType);
    }
    throw new IllegalArgumentException("unknown Analytics type kind " + type.kind());
  }

  /**
   * A Spark decimal of the same values. Spark refuses negative scales by default, so a negative
   * scale becomes a scale of 0 with as many more digits: Decimal(10, -2) holds integers of up to 12
   * digits.
   */
  private static Optional<DataType> decimal(AnalyticsType.DecimalType type) {
    int scale = Math.max(type.scale(), 0);
    int precision = type.precision() + (scale - type.scale());
    if (precision > MAX_DECIMAL_PRECISION) {
      return Optional.empty();
    }
    return Optional.of(DataTypes.createDecimalType(precision, scale));
  }
}
