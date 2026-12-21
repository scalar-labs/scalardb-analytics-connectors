package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.spark.LocalProgram.Comparator;
import com.scalar.db.analytics.connector.spark.LocalProgram.Comparison;
import com.scalar.db.analytics.connector.spark.LocalProgram.Expression;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.Test;

/**
 * The evaluation of local programs over Spark columns: each comparison as the type model defines
 * it, three-valued logic, and the filter's rows read through the stream's columns.
 */
class LocalProgramTest {
  private static Expression column(int position, DataType type) {
    return new LocalProgram.Field(position, type, true);
  }

  private static Expression literal(DataType type, Object value) {
    return new LocalProgram.Literal(type, value);
  }

  /** Compares a column of {@code values} with a literal {@code value}, row by row. */
  private static List<Boolean> compare(
      Comparison comparison, Comparator comparator, Object[] values, DataType type, Object value) {
    return Vectors.evaluate(
        new LocalProgram.Compare(comparison, comparator, column(0, type), literal(type, value)),
        values.length,
        Vectors.of(type, values));
  }

  @Test
  void floatingPointNumbersCompareAsTheTypeModelOrdersThem() {
    Object[] doubles = {
            Double.NaN,
            -0.0,
            0.0,
            Double.POSITIVE_INFINITY,
            Double.NEGATIVE_INFINITY,
            null};
    Comparator comparator = new Comparator(Comparator.Kind.DOUBLE);
    // NaN equals NaN, and follows every other value.
    assertEquals(
        Arrays.asList(true, false, false, false, false, null),
        compare(Comparison.EQUAL, comparator, doubles, DataTypes.DoubleType, Double.NaN));
    assertEquals(
        Arrays.asList(true, false, false, false, false, null),
        compare(
            Comparison.GREATER, comparator, doubles, DataTypes.DoubleType, Double.POSITIVE_INFINITY));
    assertEquals(
        Arrays.asList(false, true, true, true, true, null),
        compare(Comparison.LESS, comparator, doubles, DataTypes.DoubleType, Double.NaN));
    // -0 equals +0.
    assertEquals(
        Arrays.asList(false, true, true, false, false, null),
        compare(Comparison.EQUAL, comparator, doubles, DataTypes.DoubleType, 0.0));
    assertEquals(
        Arrays.asList(false, true, true, false, false, null),
        compare(Comparison.EQUAL, comparator, doubles, DataTypes.DoubleType, -0.0));
    Object[] floats = {Float.NaN, -0.0f, 1.5f};
    Comparator floating = new Comparator(Comparator.Kind.FLOAT);
    assertEquals(
        Arrays.asList(true, false, false),
        compare(Comparison.EQUAL, floating, floats, DataTypes.FloatType, Float.NaN));
    assertEquals(
        Arrays.asList(false, true, false),
        compare(Comparison.LESS_OR_EQUAL, floating, floats, DataTypes.FloatType, 0.0f));
  }

  @Test
  void textComparesByCodePointsAndBinaryByUnsignedBytes() {
    // U+FFFD precedes U+1F600, whose UTF-16 form starts with a smaller unit.
    Object[] text = {"\uFFFD", "\uD83D\uDE00", "a", "ab", "", "A"};
    Comparator byBytes = new Comparator(Comparator.Kind.TEXT);
    assertEquals(
        Arrays.asList(false, true, false, false, false, false),
        compare(
            Comparison.GREATER,
            byBytes,
            text,
            DataTypes.StringType,
            UTF8String.fromString("�")));
    // A string precedes every longer string it begins; no case folding.
    assertEquals(
        Arrays.asList(false, false, true, false, true, true),
        compare(Comparison.LESS, byBytes, text, DataTypes.StringType, UTF8String.fromString("ab")));
    assertEquals(
        Arrays.asList(false, false, true, false, false, false),
        compare(Comparison.EQUAL, byBytes, text, DataTypes.StringType, UTF8String.fromString("a")));
    Object[] binary = {
      new byte[] {(byte) 0x80}, new byte[] {0x7f}, new byte[] {0x7f, 0}, new byte[0]
    };
    Comparator bytes = new Comparator(Comparator.Kind.BINARY);
    assertEquals(
        Arrays.asList(false, true, true, true),
        compare(Comparison.LESS, bytes, binary, DataTypes.BinaryType, new byte[] {(byte) 0x80}));
    assertEquals(
        Arrays.asList(true, false, true, false),
        compare(Comparison.GREATER, bytes, binary, DataTypes.BinaryType, new byte[] {0x7f}));
  }

  @Test
  void comparisonsOfTwoColumns() {
    ColumnVector a = Vectors.of(DataTypes.LongType, 1L, 2L, null, 4L);
    ColumnVector b = Vectors.of(DataTypes.LongType, 2L, 2L, 3L, null);
    Expression less =
        new LocalProgram.Compare(
            Comparison.LESS,
            new Comparator(Comparator.Kind.LONG),
            column(0, DataTypes.LongType),
            column(1, DataTypes.LongType));
    assertEquals(Arrays.asList(true, false, null, null), Vectors.evaluate(less, 4, a, b));
    assertTrue(less.nullable);
    // Comparisons of Boolean results: false before true.
    Expression isNull = new LocalProgram.NullCheck(true, column(0, DataTypes.LongType));
    Expression boolLess =
        new LocalProgram.Compare(
            Comparison.LESS,
            new Comparator(Comparator.Kind.BOOLEAN),
            isNull,
            literal(DataTypes.BooleanType, true));
    assertEquals(Arrays.asList(true, true, false, true), Vectors.evaluate(boolLess, 4, a, b));
    assertFalse(boolLess.nullable);
  }

  @Test
  void logicIsThreeValued() {
    // Every pair of true, false, and null.
    Boolean[] values = {true, false, null};
    List<Boolean> lefts = new ArrayList<>();
    List<Boolean> rights = new ArrayList<>();
    for (Boolean left : values) {
      for (Boolean right : values) {
        lefts.add(left);
        rights.add(right);
      }
    }
    ColumnVector left = Vectors.of(DataTypes.BooleanType, lefts.toArray());
    ColumnVector right = Vectors.of(DataTypes.BooleanType, rights.toArray());
    Expression a = column(0, DataTypes.BooleanType);
    Expression b = column(1, DataTypes.BooleanType);
    assertEquals(
        Arrays.asList(true, false, null, false, false, false, null, false, null),
        Vectors.evaluate(new LocalProgram.Logic(true, a, b), 9, left, right));
    assertEquals(
        Arrays.asList(true, true, true, true, false, null, true, null, null),
        Vectors.evaluate(new LocalProgram.Logic(false, a, b), 9, left, right));
    assertEquals(
        Arrays.asList(false, false, false, true, true, true, null, null, null),
        Vectors.evaluate(new LocalProgram.Not(a), 9, left, right));
    assertEquals(
        Arrays.asList(false, false, false, false, false, false, true, true, true),
        Vectors.evaluate(new LocalProgram.NullCheck(true, a), 9, left, right));
    assertEquals(
        Arrays.asList(true, true, true, true, true, true, false, false, false),
        Vectors.evaluate(new LocalProgram.NullCheck(false, a), 9, left, right));
  }

  /** The filter's rows, read through the stream's columns, nested ones included. */
  @Test
  void theFilterSelectsRowsOfEveryColumn() {
    int rows = 4;
    // Rows 1 and 3: each output row reads another row of the stream's columns.
    ColumnVector keep = Vectors.of(DataTypes.BooleanType, false, true, null, true);
    StructType structType = new StructType().add("f", DataTypes.IntegerType);
    OnHeapColumnVector struct = new OnHeapColumnVector(rows, structType);
    OnHeapColumnVector arrays =
        new OnHeapColumnVector(rows, DataTypes.createArrayType(DataTypes.IntegerType));
    OnHeapColumnVector intervals = new OnHeapColumnVector(rows, DataTypes.CalendarIntervalType);
    for (int row = 0; row < rows; row++) {
      struct.getChild(0).putInt(row, row * 10);
      arrays.arrayData().putInt(row, row * 100);
      arrays.putArray(row, row, 1);
      intervals.getChild(0).putInt(row, row);
      intervals.getChild(1).putInt(row, 0);
      intervals.getChild(2).putLong(row, 0);
    }
    struct.putNull(3);
    LocalProgram program =
        new LocalProgram(
            column(0, DataTypes.BooleanType),
            List.of(
                column(1, structType),
                column(2, arrays.dataType()),
                column(3, DataTypes.CalendarIntervalType),
                literal(DataTypes.StringType, UTF8String.fromString("x")),
                new LocalProgram.NullCheck(true, column(1, structType))));
    assertArrayEquals(new int[] {0, 1, 2, 3}, program.columns());
    LocalProgram.Bound bound =
        program.bind(new ColumnVector[] {keep, struct, arrays, intervals});
    assertEquals(2, bound.select(rows));
    ColumnarBatch batch = new ColumnarBatch(bound.outputs, 2);
    // The batch reuses one row object.
    InternalRow first = batch.getRow(0);
    assertEquals(10, first.getStruct(0, 1).getInt(0));
    assertEquals(100, first.getArray(1).getInt(0));
    assertEquals(new CalendarInterval(1, 0, 0), first.getInterval(2));
    assertFalse(first.getBoolean(4));
    InternalRow second = batch.getRow(1);
    assertTrue(second.isNullAt(0));
    assertEquals(300, second.getArray(1).getInt(0));
    assertEquals(new CalendarInterval(3, 0, 0), second.getInterval(2));
    assertEquals("x", second.getUTF8String(3).toString());
    assertTrue(second.getBoolean(4));
    assertEquals(1, bound.outputs[0].numNulls());
    assertTrue(bound.outputs[0].hasNull());
    assertEquals(0, bound.outputs[2].numNulls());
    // A batch none of whose rows is kept.
    LocalProgram.Bound none =
        program.bind(
            new ColumnVector[] {
              Vectors.of(DataTypes.BooleanType, false, null), struct, arrays, intervals
            });
    assertEquals(0, none.select(2));
  }

  /**
   * Every accessor of a kept row reads the stream's row the filter kept, which is not the output
   * row's own position: the filter drops the stream's first row.
   */
  @Test
  void everyAccessorReadsTheKeptRow() {
    Object[][] columns = {
      {DataTypes.BooleanType, true, false},
      {DataTypes.ByteType, (byte) 1, (byte) 2},
      {DataTypes.ShortType, (short) 1, (short) 2},
      {DataTypes.IntegerType, 1, 2},
      {DataTypes.LongType, 1L, 2L},
      {DataTypes.FloatType, 1f, 2f},
      {DataTypes.DoubleType, 1.0, 2.0},
      {
        DataTypes.createDecimalType(10, 2),
        Decimal.apply(new BigDecimal("1.25"), 10, 2),
        Decimal.apply(new BigDecimal("2.50"), 10, 2)
      },
      {
        DataTypes.createDecimalType(38, 0),
        Decimal.apply(new BigDecimal("1"), 38, 0),
        Decimal.apply(new BigDecimal("12345678901234567890123"), 38, 0)
      },
      {DataTypes.StringType, UTF8String.fromString("a"), UTF8String.fromString("b")},
      {DataTypes.BinaryType, new byte[] {1}, new byte[] {2}},
    };
    int n = columns.length;
    ColumnVector[] remote = new ColumnVector[n + 2];
    List<Expression> outputs = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      DataType type = (DataType) columns[i][0];
      // Rows: a dropped value, a kept value, a kept null.
      remote[i] = Vectors.of(type, columns[i][1], columns[i][2], null);
      outputs.add(column(i, type));
    }
    MapType mapType = DataTypes.createMapType(DataTypes.IntegerType, DataTypes.IntegerType);
    OnHeapColumnVector map = new OnHeapColumnVector(3, mapType);
    for (int row = 0; row < 2; row++) {
      map.getChild(0).putInt(row, row + 1);
      map.getChild(1).putInt(row, (row + 1) * 10);
      map.putArray(row, row, 1);
    }
    map.putNull(2);
    remote[n] = map;
    outputs.add(column(n, mapType));
    remote[n + 1] = Vectors.of(DataTypes.BooleanType, false, true, true);
    LocalProgram.Bound bound =
        new LocalProgram(column(n + 1, DataTypes.BooleanType), outputs).bind(remote);
    assertEquals(2, bound.select(3));
    ColumnarBatch batch = new ColumnarBatch(bound.outputs, 2);
    InternalRow kept = batch.getRow(0);
    for (int i = 0; i < n; i++) {
      DataType type = (DataType) columns[i][0];
      Object value = kept.get(i, type);
      if (value instanceof byte[]) {
        assertArrayEquals((byte[]) columns[i][2], (byte[]) value, type.simpleString());
      } else {
        assertEquals(columns[i][2], value, type.simpleString());
      }
      assertEquals(1, bound.outputs[i].numNulls(), type.simpleString());
    }
    assertEquals(2, kept.getMap(n).keyArray().getInt(0));
    assertEquals(20, kept.getMap(n).valueArray().getInt(0));
    InternalRow nulls = batch.getRow(1);
    for (int i = 0; i <= n; i++) {
      assertTrue(nulls.isNullAt(i), "column " + i);
    }
  }

  @Test
  void withoutAFilterEveryRowIsKept() {
    ColumnVector values = Vectors.of(DataTypes.IntegerType, 1, 2, 3);
    LocalProgram.Bound bound =
        LocalProgram.identity(List.of(DataTypes.IntegerType)).bind(new ColumnVector[] {values});
    assertEquals(3, bound.select(3));
    // The stream's own column, without a view.
    assertTrue(bound.outputs[0] == values);
  }

  @Test
  void aNullLiteralIsNullInEveryRow() {
    ColumnVector values = Vectors.of(DataTypes.IntegerType, 1, null);
    Expression literal = literal(DataTypes.IntegerType, null);
    assertTrue(literal.nullable);
    ColumnVector constant = literal.column(new ColumnVector[0]);
    assertTrue(constant.isNullAt(0));
    assertNull(constant.getUTF8String(0));
    assertEquals(
        Arrays.asList(null, null),
        Vectors.evaluate(
            new LocalProgram.Compare(
                Comparison.EQUAL, new Comparator(Comparator.Kind.INT), column(0, DataTypes.IntegerType), literal),
            2,
            values));
  }

  /** The program travels to executors in the reader factory, by Java serialization. */
  @Test
  void aProgramSurvivesSerialization() throws Exception {
    LocalProgram program =
        new LocalProgram(
            new LocalProgram.Logic(
                false,
                new LocalProgram.Compare(
                    Comparison.GREATER_OR_EQUAL,
                    new Comparator(Comparator.Kind.DECIMAL, 10, 2),
                    column(0, DataTypes.createDecimalType(10, 2)),
                    literal(
                        DataTypes.createDecimalType(10, 2),
                        org.apache.spark.sql.types.Decimal.apply("10.50"))),
                new LocalProgram.Not(
                    new LocalProgram.Compare(
                        Comparison.EQUAL,
                        new Comparator(Comparator.Kind.TEXT),
                        column(1, DataTypes.StringType),
                        literal(DataTypes.StringType, UTF8String.fromString("x"))))),
            List.of(column(1, DataTypes.StringType)));
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(program);
    }
    LocalProgram copy;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      copy = (LocalProgram) in.readObject();
    }
    ColumnVector decimals =
        Vectors.of(
            DataTypes.createDecimalType(10, 2),
            org.apache.spark.sql.types.Decimal.apply("10.49"),
            org.apache.spark.sql.types.Decimal.apply("10.50"),
            org.apache.spark.sql.types.Decimal.apply("1.00"));
    ColumnVector text = Vectors.of(DataTypes.StringType, "x", "x", "y");
    LocalProgram.Bound bound = copy.bind(new ColumnVector[] {decimals, text});
    assertEquals(2, bound.select(3));
    assertEquals("x", bound.outputs[0].getUTF8String(0).toString());
    assertEquals("y", bound.outputs[0].getUTF8String(1).toString());
  }
}
