package com.scalar.db.analytics.connector.spark;

import java.util.Arrays;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * The columns a {@link LocalProgram} gives Spark besides the stream's own: the rows its filter
 * keeps, read through the stream's columns without a copy; a literal's value in every row; and a
 * Boolean expression evaluated row by row. Each accessor that returns an object returns null for a
 * null slot, as {@link ColumnVector} requires.
 */
final class LocalColumns {
  private LocalColumns() {}

  /** The rows of the current batch that a filter keeps, in order. */
  static final class Selection {
    private int[] rows = new int[0];
    private int size;

    void clear(int capacity) {
      if (rows.length < capacity) {
        rows = new int[capacity];
      }
      size = 0;
    }

    void add(int row) {
      rows[size++] = row;
    }

    int size() {
      return size;
    }

    int row(int index) {
      return rows[index];
    }
  }

  /** The rows of a column that a selection keeps, in their order. */
  static final class Selected extends ColumnVector {
    private final ColumnVector column;
    private final Selection selection;

    Selected(ColumnVector column, Selection selection) {
      super(column.dataType());
      this.column = column;
      this.selection = selection;
    }

    /** The underlying columns belong to the stream, which the reader closes. */
    @Override
    public void close() {}

    @Override
    public boolean hasNull() {
      return numNulls() > 0;
    }

    @Override
    public int numNulls() {
      if (!column.hasNull()) {
        return 0;
      }
      int nulls = 0;
      for (int i = 0; i < selection.size(); i++) {
        if (column.isNullAt(selection.row(i))) {
          nulls++;
        }
      }
      return nulls;
    }

    @Override
    public boolean isNullAt(int rowId) {
      return column.isNullAt(selection.row(rowId));
    }

    @Override
    public boolean getBoolean(int rowId) {
      return column.getBoolean(selection.row(rowId));
    }

    @Override
    public byte getByte(int rowId) {
      return column.getByte(selection.row(rowId));
    }

    @Override
    public short getShort(int rowId) {
      return column.getShort(selection.row(rowId));
    }

    @Override
    public int getInt(int rowId) {
      return column.getInt(selection.row(rowId));
    }

    @Override
    public long getLong(int rowId) {
      return column.getLong(selection.row(rowId));
    }

    @Override
    public float getFloat(int rowId) {
      return column.getFloat(selection.row(rowId));
    }

    @Override
    public double getDouble(int rowId) {
      return column.getDouble(selection.row(rowId));
    }

    @Override
    public ColumnarArray getArray(int rowId) {
      return column.getArray(selection.row(rowId));
    }

    @Override
    public ColumnarMap getMap(int rowId) {
      return column.getMap(selection.row(rowId));
    }

    @Override
    public Decimal getDecimal(int rowId, int precision, int scale) {
      return column.getDecimal(selection.row(rowId), precision, scale);
    }

    @Override
    public UTF8String getUTF8String(int rowId) {
      return column.getUTF8String(selection.row(rowId));
    }

    @Override
    public byte[] getBinary(int rowId) {
      return column.getBinary(selection.row(rowId));
    }

    @Override
    public CalendarInterval getInterval(int rowId) {
      return column.getInterval(selection.row(rowId));
    }

    /** A struct's field, through the same selection, as {@code getStruct} reads it. */
    @Override
    public ColumnVector getChild(int ordinal) {
      return new Selected(column.getChild(ordinal), selection);
    }
  }

  /** A column whose every row is a literal's value. */
  static final class Constant extends ColumnVector {
    private final Object value;

    Constant(DataType type, Object value) {
      super(type);
      this.value = value;
    }

    @Override
    public void close() {}

    @Override
    public boolean hasNull() {
      return value == null;
    }

    @Override
    public int numNulls() {
      // Spark asks only to skip null checks; any row count is the same answer.
      return value == null ? Integer.MAX_VALUE : 0;
    }

    @Override
    public boolean isNullAt(int rowId) {
      return value == null;
    }

    @Override
    public boolean getBoolean(int rowId) {
      return (Boolean) value;
    }

    @Override
    public byte getByte(int rowId) {
      return (Byte) value;
    }

    @Override
    public short getShort(int rowId) {
      return (Short) value;
    }

    @Override
    public int getInt(int rowId) {
      return (Integer) value;
    }

    @Override
    public long getLong(int rowId) {
      return (Long) value;
    }

    @Override
    public float getFloat(int rowId) {
      return (Float) value;
    }

    @Override
    public double getDouble(int rowId) {
      return (Double) value;
    }

    @Override
    public ColumnarArray getArray(int rowId) {
      return null;
    }

    @Override
    public ColumnarMap getMap(int rowId) {
      return null;
    }

    @Override
    public Decimal getDecimal(int rowId, int precision, int scale) {
      return (Decimal) value;
    }

    @Override
    public UTF8String getUTF8String(int rowId) {
      return (UTF8String) value;
    }

    @Override
    public byte[] getBinary(int rowId) {
      return value == null ? null : Arrays.copyOf((byte[]) value, ((byte[]) value).length);
    }

    @Override
    public ColumnVector getChild(int ordinal) {
      throw new UnsupportedOperationException("a literal of the Spark adapter has no fields");
    }
  }

  /** A Boolean expression's value in each row, evaluated when read. */
  static final class Evaluated extends ColumnVector {
    private final LocalProgram.Condition condition;

    Evaluated(LocalProgram.Condition condition) {
      super(org.apache.spark.sql.types.DataTypes.BooleanType);
      this.condition = condition;
    }

    @Override
    public void close() {}

    /** Unknown without evaluating every row, so possibly. */
    @Override
    public boolean hasNull() {
      return true;
    }

    @Override
    public int numNulls() {
      return Integer.MAX_VALUE;
    }

    @Override
    public boolean isNullAt(int rowId) {
      return condition.evaluate(rowId) == LocalProgram.Condition.NULL;
    }

    @Override
    public boolean getBoolean(int rowId) {
      return condition.evaluate(rowId) == LocalProgram.Condition.TRUE;
    }

    private UnsupportedOperationException unsupported() {
      return new UnsupportedOperationException("a Boolean column has no such accessor");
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
    public Decimal getDecimal(int rowId, int precision, int scale) {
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
}
