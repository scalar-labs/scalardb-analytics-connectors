package com.scalar.db.analytics.connector.spark;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.vectorized.ColumnVector;

/**
 * The local plan of an adopted result as the reader runs it: an optional filter and the output
 * columns, as expressions over the columns of the remote output ("Applying a planned result" in the
 * adapter conventions). {@link LocalPlans} lowers it from the planned result on the driver; it
 * travels to executors in the reader factory, so it holds only serializable values and nothing
 * native.
 *
 * <p>Expressions have the meaning of their Substrait functions over Analytics types ("Comparison"
 * in the type model): a comparison with null is null, {@code and} and {@code or} follow three-valued
 * logic, and each comparison compares as its operands' Analytics type does, over the values in the
 * Spark types of the adapter's mapping.
 */
final class LocalProgram implements Serializable {
  private static final long serialVersionUID = 1L;

  /** Keeps the rows for which it is true; null when the local plan has no filter. */
  final Expression filter;

  /** The output columns, in the order of the scan's read schema. */
  final List<Expression> outputs;

  LocalProgram(Expression filter, List<Expression> outputs) {
    this.filter = filter;
    this.outputs = List.copyOf(outputs);
  }

  /** The program of a result without a local plan: each remote column is an output. */
  static LocalProgram identity(List<DataType> remote) {
    List<Expression> outputs = new ArrayList<>();
    for (int i = 0; i < remote.size(); i++) {
      outputs.add(new Field(i, remote.get(i), true));
    }
    return new LocalProgram(null, outputs);
  }

  /** The positions of the remote columns the program reads, in order. */
  int[] columns() {
    TreeSet<Integer> columns = new TreeSet<>();
    if (filter != null) {
      filter.collectColumns(columns);
    }
    for (Expression output : outputs) {
      output.collectColumns(columns);
    }
    return columns.stream().mapToInt(Integer::intValue).toArray();
  }

  /**
   * The program over one stream's columns.
   *
   * @param remote the remote output's columns, of which those {@link #columns()} names are set
   */
  Bound bind(ColumnVector[] remote) {
    return new Bound(this, remote);
  }

  /** The program bound to a stream's columns, which it reads batch after batch. */
  static final class Bound {
    private final Condition filter;
    private final LocalColumns.Selection selection;

    /** The output columns, through the selection when there is a filter. */
    final ColumnVector[] outputs;

    private Bound(LocalProgram program, ColumnVector[] remote) {
      this.filter = program.filter == null ? null : program.filter.condition(remote);
      this.selection = filter == null ? null : new LocalColumns.Selection();
      this.outputs = new ColumnVector[program.outputs.size()];
      for (int i = 0; i < outputs.length; i++) {
        ColumnVector column = program.outputs.get(i).column(remote);
        outputs[i] = selection == null ? column : new LocalColumns.Selected(column, selection);
      }
    }

    /**
     * Applies the filter to a batch of the stream and returns the number of output rows: the rows
     * for which the filter is true, or every row when there is none.
     */
    int select(int rows) {
      if (filter == null) {
        return rows;
      }
      selection.clear(rows);
      for (int row = 0; row < rows; row++) {
        if (filter.evaluate(row) == Condition.TRUE) {
          selection.add(row);
        }
      }
      return selection.size();
    }
  }

  /** An expression of the local plan; its value has a Spark type of the adapter's mapping. */
  abstract static class Expression implements Serializable {
    private static final long serialVersionUID = 1L;

    final DataType type;

    /** Whether its value may be null. */
    final boolean nullable;

    Expression(DataType type, boolean nullable) {
      this.type = type;
      this.nullable = nullable;
    }

    abstract void collectColumns(TreeSet<Integer> columns);

    /** The expression's values over a stream's columns, row by row. */
    abstract ColumnVector column(ColumnVector[] remote);

    /** The Boolean expression over a stream's columns. */
    Condition condition(ColumnVector[] remote) {
      ColumnVector column = column(remote);
      return row ->
          column.isNullAt(row)
              ? Condition.NULL
              : column.getBoolean(row) ? Condition.TRUE : Condition.FALSE;
    }
  }

  /** A column of the remote output. */
  static final class Field extends Expression {
    private static final long serialVersionUID = 1L;

    final int position;

    Field(int position, DataType type, boolean nullable) {
      super(type, nullable);
      this.position = position;
    }

    @Override
    void collectColumns(TreeSet<Integer> columns) {
      columns.add(position);
    }

    @Override
    ColumnVector column(ColumnVector[] remote) {
      return Objects.requireNonNull(remote[position], "an unbound remote column");
    }
  }

  /** A literal, in Spark's internal representation of its type; null for a null literal. */
  static final class Literal extends Expression {
    private static final long serialVersionUID = 1L;

    final Object value;

    Literal(DataType type, Object value) {
      super(type, value == null);
      this.value = value;
    }

    @Override
    void collectColumns(TreeSet<Integer> columns) {}

    @Override
    ColumnVector column(ColumnVector[] remote) {
      return new LocalColumns.Constant(type, value);
    }
  }

  /** An expression with a Boolean value: a comparison, a null check, or a logical operator. */
  abstract static class BooleanExpression extends Expression {
    private static final long serialVersionUID = 1L;

    BooleanExpression(boolean nullable) {
      super(DataTypes.BooleanType, nullable);
    }

    @Override
    ColumnVector column(ColumnVector[] remote) {
      return new LocalColumns.Evaluated(condition(remote));
    }

    @Override
    abstract Condition condition(ColumnVector[] remote);
  }

  /** The six comparison functions of Substrait's comparison extension. */
  enum Comparison {
    EQUAL,
    NOT_EQUAL,
    LESS,
    LESS_OR_EQUAL,
    GREATER,
    GREATER_OR_EQUAL;

    /** Whether two values that compare as {@code order} (negative, zero, positive) satisfy it. */
    boolean test(int order) {
      switch (this) {
        case EQUAL:
          return order == 0;
        case NOT_EQUAL:
          return order != 0;
        case LESS:
          return order < 0;
        case LESS_OR_EQUAL:
          return order <= 0;
        case GREATER:
          return order > 0;
        default:
          return order >= 0;
      }
    }
  }

  /** A comparison of two operands of the same Analytics type; null if either is null. */
  static final class Compare extends BooleanExpression {
    private static final long serialVersionUID = 1L;

    final Comparison comparison;
    final Comparator comparator;
    final Expression left;
    final Expression right;

    Compare(Comparison comparison, Comparator comparator, Expression left, Expression right) {
      super(left.nullable || right.nullable);
      this.comparison = comparison;
      this.comparator = comparator;
      this.left = left;
      this.right = right;
    }

    @Override
    void collectColumns(TreeSet<Integer> columns) {
      left.collectColumns(columns);
      right.collectColumns(columns);
    }

    @Override
    Condition condition(ColumnVector[] remote) {
      ColumnVector a = left.column(remote);
      ColumnVector b = right.column(remote);
      return row -> {
        if (a.isNullAt(row) || b.isNullAt(row)) {
          return Condition.NULL;
        }
        return comparison.test(comparator.compare(a, b, row)) ? Condition.TRUE : Condition.FALSE;
      };
    }
  }

  /** {@code is_null} or {@code is_not_null}: never null. */
  static final class NullCheck extends BooleanExpression {
    private static final long serialVersionUID = 1L;

    final boolean isNull;
    final Expression operand;

    NullCheck(boolean isNull, Expression operand) {
      super(false);
      this.isNull = isNull;
      this.operand = operand;
    }

    @Override
    void collectColumns(TreeSet<Integer> columns) {
      operand.collectColumns(columns);
    }

    @Override
    Condition condition(ColumnVector[] remote) {
      ColumnVector column = operand.column(remote);
      return row -> column.isNullAt(row) == isNull ? Condition.TRUE : Condition.FALSE;
    }
  }

  /** {@code and} or {@code or} of two Boolean operands, in three-valued logic. */
  static final class Logic extends BooleanExpression {
    private static final long serialVersionUID = 1L;

    final boolean and;
    final Expression left;
    final Expression right;

    Logic(boolean and, Expression left, Expression right) {
      super(left.nullable || right.nullable);
      this.and = and;
      this.left = left;
      this.right = right;
    }

    @Override
    void collectColumns(TreeSet<Integer> columns) {
      left.collectColumns(columns);
      right.collectColumns(columns);
    }

    @Override
    Condition condition(ColumnVector[] remote) {
      Condition a = left.condition(remote);
      Condition b = right.condition(remote);
      // The value that decides the result whatever the other operand is.
      byte decisive = and ? Condition.FALSE : Condition.TRUE;
      return row -> {
        byte x = a.evaluate(row);
        if (x == decisive) {
          return decisive;
        }
        byte y = b.evaluate(row);
        if (y == decisive) {
          return decisive;
        }
        return x == Condition.NULL || y == Condition.NULL ? Condition.NULL : x;
      };
    }
  }

  /** {@code not}: null for null. */
  static final class Not extends BooleanExpression {
    private static final long serialVersionUID = 1L;

    final Expression operand;

    Not(Expression operand) {
      super(operand.nullable);
      this.operand = operand;
    }

    @Override
    void collectColumns(TreeSet<Integer> columns) {
      operand.collectColumns(columns);
    }

    @Override
    Condition condition(ColumnVector[] remote) {
      Condition condition = operand.condition(remote);
      return row -> {
        byte value = condition.evaluate(row);
        return value == Condition.NULL ? Condition.NULL : (byte) (1 - value);
      };
    }
  }

  /** A Boolean expression bound to a stream's columns: true, false, or null for each row. */
  @FunctionalInterface
  interface Condition {
    byte FALSE = 0;
    byte TRUE = 1;
    byte NULL = 2;

    byte evaluate(int row);
  }

  /**
   * How values of one Analytics type compare ("Comparison" in the type model), over the Spark type
   * that holds them.
   */
  static final class Comparator implements Serializable {
    private static final long serialVersionUID = 1L;

    enum Kind {
      /** false before true. */
      BOOLEAN,
      BYTE,
      SHORT,
      INT,
      LONG,
      /** Numeric; -0 equals +0, and NaN equals NaN and follows every other value. */
      FLOAT,
      DOUBLE,
      DECIMAL,
      /** By UTF-8 bytes, unsigned: code point order. */
      TEXT,
      /** By bytes, unsigned; a value precedes every longer value it begins. */
      BINARY
    }

    final Kind kind;

    /** The precision and scale of a decimal's Spark type; 0 for the other kinds. */
    final int precision;

    final int scale;

    Comparator(Kind kind, int precision, int scale) {
      this.kind = kind;
      this.precision = precision;
      this.scale = scale;
    }

    Comparator(Kind kind) {
      this(kind, 0, 0);
    }

    /** Compares the non-null values of two columns at a row. */
    int compare(ColumnVector a, ColumnVector b, int row) {
      switch (kind) {
        case BOOLEAN:
          return Boolean.compare(a.getBoolean(row), b.getBoolean(row));
        case BYTE:
          return Byte.compare(a.getByte(row), b.getByte(row));
        case SHORT:
          return Short.compare(a.getShort(row), b.getShort(row));
        case INT:
          return Integer.compare(a.getInt(row), b.getInt(row));
        case LONG:
          return Long.compare(a.getLong(row), b.getLong(row));
        case FLOAT:
          return compareFloating(a.getFloat(row), b.getFloat(row));
        case DOUBLE:
          return compareFloating(a.getDouble(row), b.getDouble(row));
        case DECIMAL:
          return a.getDecimal(row, precision, scale).compare(b.getDecimal(row, precision, scale));
        case TEXT:
          return a.getUTF8String(row).binaryCompare(b.getUTF8String(row));
        default:
          return Arrays.compareUnsigned(a.getBinary(row), b.getBinary(row));
      }
    }

    /** The floating-point order of the type model: -0 = +0, and NaN = NaN, after +infinity. */
    static int compareFloating(double a, double b) {
      boolean aNaN = Double.isNaN(a);
      boolean bNaN = Double.isNaN(b);
      if (aNaN || bNaN) {
        return Boolean.compare(aNaN, bNaN);
      }
      // -0.0 == 0.0 holds for primitives.
      return a == b ? 0 : a < b ? -1 : 1;
    }
  }
}
