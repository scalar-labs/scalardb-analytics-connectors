package com.scalar.db.analytics.connector.spark;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.unsafe.types.UTF8String;

/** Spark column vectors of given values, in Spark's internal representation of their type. */
final class Vectors {
  private Vectors() {}

  /** A column of a scalar type; a null value is a null slot. */
  static ColumnVector of(DataType type, Object... values) {
    OnHeapColumnVector vector = new OnHeapColumnVector(Math.max(values.length, 1), type);
    for (int row = 0; row < values.length; row++) {
      Object value = values[row];
      if (value == null) {
        vector.putNull(row);
      } else if (type instanceof BooleanType) {
        vector.putBoolean(row, (Boolean) value);
      } else if (type instanceof ByteType) {
        vector.putByte(row, (Byte) value);
      } else if (type instanceof ShortType) {
        vector.putShort(row, (Short) value);
      } else if (type instanceof FloatType) {
        vector.putFloat(row, (Float) value);
      } else if (type instanceof DoubleType) {
        vector.putDouble(row, (Double) value);
      } else if (type instanceof DecimalType) {
        vector.putDecimal(row, (Decimal) value, ((DecimalType) type).precision());
      } else if (type instanceof StringType) {
        byte[] bytes =
            value instanceof UTF8String
                ? ((UTF8String) value).getBytes()
                : value.toString().getBytes(StandardCharsets.UTF_8);
        vector.putByteArray(row, bytes);
      } else if (type instanceof BinaryType) {
        vector.putByteArray(row, (byte[]) value);
      } else if (value instanceof Integer) {
        vector.putInt(row, (Integer) value);
      } else if (value instanceof Long) {
        vector.putLong(row, (Long) value);
      } else {
        throw new IllegalArgumentException("no test vector of " + type);
      }
    }
    return vector;
  }

  /** The values of a Boolean expression over columns: true, false, or null for each row. */
  static List<Boolean> evaluate(
      LocalProgram.Expression expression, int rows, ColumnVector... columns) {
    LocalProgram.Condition condition = expression.condition(columns);
    List<Boolean> values = new ArrayList<>();
    for (int row = 0; row < rows; row++) {
      byte value = condition.evaluate(row);
      values.add(value == LocalProgram.Condition.NULL ? null : value == LocalProgram.Condition.TRUE);
    }
    return values;
  }
}
