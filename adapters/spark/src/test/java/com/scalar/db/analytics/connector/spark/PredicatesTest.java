package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.DataSource;
import com.scalar.db.analytics.connector.LibrarySettings;
import com.scalar.db.analytics.connector.PushdownResult;
import com.scalar.db.analytics.connector.Session;
import com.scalar.db.analytics.connector.TableRecord;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Expression;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Plan;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Rel;
import com.scalar.db.analytics.connector.spark.shaded.substrait.SimpleExtensionDeclaration;
import java.math.BigInteger;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DayTimeIntervalType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The translation of Spark's V2 predicates, against the test Connector's table {@code values},
 * which has a column of every Analytics type, in a JVM of its own.
 *
 * <p>Each offered condition is planned: the library validates every offered plan, so a plan that is
 * not {@code invalid request} meets the contract's profile ("Tests" in the adapter conventions).
 * The test Connector plans only the table read remotely and returns the filter in its local plan,
 * which the Connector regenerates from what it understood; that condition is compared with the
 * offered one.
 */
class PredicatesTest {
  private static final List<String> VALUES = List.of("test", "values");

  private static DataSource dataSource;
  private static Session session;
  private static List<BaseColumn> base;
  private static Predicates predicates;

  @BeforeAll
  static void open() {
    ConnectorLibrary library =
        ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));
    library.initialize(LibrarySettings.builder().build());
    dataSource = library.openDataSource("test", Map.of("label", "spark-predicates"));
    session = dataSource.openSession();
    TableRecord.Read values =
        (TableRecord.Read)
            session.readTableMetadata(List.of(VALUES), Duration.ofSeconds(10)).records().get(0);
    base = BaseColumn.of(values.tableMetadata());
    Map<String, BaseColumn> columns = new LinkedHashMap<>();
    for (BaseColumn column : base) {
      columns.put(column.name, column);
    }
    predicates = new Predicates(columns);
  }

  @AfterAll
  static void close() {
    session.close();
    dataSource.close();
  }

  private static org.apache.spark.sql.connector.expressions.Expression column(String name) {
    return Expressions.column(name);
  }

  private static org.apache.spark.sql.connector.expressions.Expression literal(
      Object value, DataType type) {
    return new LiteralValue<>(value, type);
  }

  private static Predicate predicate(
      String name, org.apache.spark.sql.connector.expressions.Expression... children) {
    return new Predicate(name, children);
  }

  /**
   * Translates, plans, and returns the condition as the offered plan states it, after checking that
   * the Connector's local filter states the same.
   */
  private static String offered(Predicate predicate) throws Exception {
    Expression condition =
        predicates
            .translate(predicate)
            .orElseThrow(() -> new AssertionError(predicate + " is not translated"));
    Plan offered = OfferedPlans.plan(VALUES, base, null, List.of(condition));
    PushdownResult result = session.planPushdown(offered.toByteArray());
    assertEquals(PushdownResult.Kind.PLANNED, result.kind(), predicate + ": " + result);
    PushdownResult.Planned planned = (PushdownResult.Planned) result;
    try {
      Plan local = Plan.parseFrom(planned.localPlan().orElseThrow());
      String stated = render(condition, functions(offered));
      assertEquals(
          stated, render(filter(local).getCondition(), functions(local)), predicate.toString());
      return stated;
    } finally {
      planned.remoteExecution().close();
    }
  }

  private static Optional<?> notOffered(Predicate predicate) {
    return predicates.translate(predicate);
  }

  /** The filter of a local plan: under its root, or under its projection. */
  private static com.scalar.db.analytics.connector.spark.shaded.substrait.FilterRel filter(
      Plan plan) {
    Rel rel = plan.getRelations(0).getRoot().getInput();
    while (!rel.hasFilter()) {
      assertTrue(rel.hasProject(), rel.toString());
      rel = rel.getProject().getInput();
    }
    return rel.getFilter();
  }

  /** The functions a plan declares, by anchor, named without their signature. */
  private static Map<Integer, String> functions(Plan plan) {
    Map<Integer, String> functions = new HashMap<>();
    for (SimpleExtensionDeclaration declaration : plan.getExtensionsList()) {
      if (declaration.hasExtensionFunction()) {
        String name = declaration.getExtensionFunction().getName();
        functions.put(declaration.getExtensionFunction().getFunctionAnchor(), name.split(":")[0]);
      }
    }
    return functions;
  }

  /** Writes a condition with column positions as names, literals with their kind. */
  private static String render(Expression expression, Map<Integer, String> functions) {
    if (expression.hasSelection()) {
      return base.get(expression.getSelection().getDirectReference().getStructField().getField())
          .name;
    }
    if (expression.hasScalarFunction()) {
      return functions.get(expression.getScalarFunction().getFunctionReference())
          + expression.getScalarFunction().getArgumentsList().stream()
              .map(argument -> render(argument.getValue(), functions))
              .collect(Collectors.joining(", ", "(", ")"));
    }
    return render(expression.getLiteral());
  }

  @SuppressWarnings("deprecation")
  private static String render(Expression.Literal literal) {
    switch (literal.getLiteralTypeCase()) {
      case DECIMAL:
        {
          byte[] bytes = literal.getDecimal().getValue().toByteArray();
          byte[] bigEndian = new byte[bytes.length];
          for (int i = 0; i < bytes.length; i++) {
            bigEndian[i] = bytes[bytes.length - 1 - i];
          }
          return "decimal<"
              + literal.getDecimal().getPrecision()
              + ","
              + literal.getDecimal().getScale()
              + ">("
              + new BigInteger(bigEndian)
              + ")";
        }
      case USER_DEFINED:
        return "logical<"
            + literal.getUserDefined().getTypeParameters(0).getString()
            + ">("
            + render(literal.getUserDefined().getStruct().getFields(0))
            + ")";
      case INTERVAL_DAY_TO_SECOND:
        {
          // The library writes durations with the deprecated microseconds.
          Expression.Literal.IntervalDayToSecond interval = literal.getIntervalDayToSecond();
          boolean micros =
              interval.getPrecisionModeCase()
                  == Expression.Literal.IntervalDayToSecond.PrecisionModeCase.MICROSECONDS;
          return "interval_day("
              + interval.getDays()
              + "d "
              + interval.getSeconds()
              + "s "
              + (micros ? interval.getMicroseconds() : interval.getSubseconds())
              + "/10^"
              + (micros ? 6 : interval.getPrecision())
              + ")";
        }
      case PRECISION_TIME:
        return "time(" + literal.getPrecisionTime().getValue() + ")";
      case PRECISION_TIMESTAMP:
        return "timestamp(" + literal.getPrecisionTimestamp().getValue() + ")";
      case PRECISION_TIMESTAMP_TZ:
        return "timestamp_tz(" + literal.getPrecisionTimestampTz().getValue() + ")";
      case BINARY:
        return "binary" + java.util.Arrays.toString(literal.getBinary().toByteArray());
      default:
        {
          // The field's name and value, such as `i32: 42`.
          String text = literal.toString().trim();
          return text.replace("\n", " ");
        }
    }
  }

  @Test
  void comparisonsOfEveryOrderedType() throws Exception {
    assertEquals(
        "gt(i32, i32: 41)",
        offered(predicate(">", column("i32"), literal(41, DataTypes.IntegerType))));
    assertEquals(
        "lt(i8, i8: 8)",
        offered(predicate("<", column("i8"), literal((byte) 8, DataTypes.ByteType))));
    assertEquals(
        "gte(i16, i16: 7)",
        offered(predicate(">=", column("i16"), literal((short) 7, DataTypes.ShortType))));
    assertEquals(
        "lte(i64, i64: 42)",
        offered(predicate("<=", column("i64"), literal(42L, DataTypes.LongType))));
    assertEquals(
        "equal(b, boolean: true)",
        offered(predicate("=", column("b"), literal(true, DataTypes.BooleanType))));
    assertEquals(
        "not_equal(f32, fp32: 0.5)",
        offered(predicate("<>", column("f32"), literal(0.5f, DataTypes.FloatType))));
    assertEquals(
        "equal(f64, fp64: NaN)",
        offered(predicate("=", column("f64"), literal(Double.NaN, DataTypes.DoubleType))));
    assertEquals(
        "equal(txt, string: \"text\")",
        offered(
            predicate(
                "=", column("txt"), literal(UTF8String.fromString("text"), DataTypes.StringType))));
    assertEquals(
        "gt(blb, binary[1, 2])",
        offered(predicate(">", column("blb"), literal(new byte[] {1, 2}, DataTypes.BinaryType))));
    assertEquals(
        "lt(d, date: 20455)",
        offered(predicate("<", column("d"), literal(20455, DataTypes.DateType))));
    assertEquals(
        "gt(ts, timestamp(1767349230000000))",
        offered(
            predicate(
                ">", column("ts"), literal(1_767_349_230_000_000L, DataTypes.TimestampNTZType))));
    assertEquals(
        "gt(tstz, timestamp_tz(1767349230000000))",
        offered(
            predicate(
                ">", column("tstz"), literal(1_767_349_230_000_000L, DataTypes.TimestampType))));
    // A literal on the left keeps its place.
    assertEquals(
        "lt(i32: 5, i32)",
        offered(predicate("<", literal(5, DataTypes.IntegerType), column("i32"))));
    // Two columns of one type.
    assertEquals("lt(i64, i64)", offered(predicate("<", column("i64"), column("i64"))));
  }

  @Test
  void decimalsAndDurations() throws Exception {
    assertEquals(
        "equal(dec, decimal<10,2>(-1050))",
        offered(
            predicate(
                "=",
                column("dec"),
                literal(Decimal.apply("-10.50"), DataTypes.createDecimalType(10, 2)))));
    assertEquals(
        "gt(d128, decimal<38,2>(99999999999999999999999999999999999999))",
        offered(
            predicate(
                ">",
                column("d128"),
                literal(
                    Decimal.apply(
                        new java.math.BigDecimal("999999999999999999999999999999999999.99")),
                    DataTypes.createDecimalType(38, 2)))));
    DataType dayToSecond =
        DataTypes.createDayTimeIntervalType(
            DayTimeIntervalType.DAY(), DayTimeIntervalType.SECOND());
    assertEquals(
        "gt(dur, interval_day(1d 3661s 500000/10^6))",
        offered(predicate(">", column("dur"), literal(90_061_500_000L, dayToSecond))));
    assertEquals(
        "lt(dur, interval_day(-1d -3661s -500000/10^6))",
        offered(predicate("<", column("dur"), literal(-90_061_500_000L, dayToSecond))));
  }

  @Test
  void unsignedIntegersInTheirRange() throws Exception {
    assertEquals(
        "equal(u8, logical<unsigned_byte>(i16: 255))",
        offered(predicate("=", column("u8"), literal((short) 255, DataTypes.ShortType))));
    assertEquals(
        "lt(u16, logical<unsigned_smallint>(i32: 65535))",
        offered(predicate("<", column("u16"), literal(65535, DataTypes.IntegerType))));
    assertEquals(
        "gt(u32, logical<unsigned_int>(i64: 4294967295))",
        offered(predicate(">", column("u32"), literal(4_294_967_295L, DataTypes.LongType))));
    assertEquals(
        "gte(u64, logical<unsigned_bigint>(decimal<20,0>(18446744073709551615)))",
        offered(
            predicate(
                ">=",
                column("u64"),
                literal(
                    Decimal.apply("18446744073709551615"), DataTypes.createDecimalType(20, 0)))));
    // Out of range: Spark compares them, always false or true.
    assertEquals(
        Optional.empty(),
        notOffered(predicate("=", column("u8"), literal((short) 256, DataTypes.ShortType))));
    assertEquals(
        Optional.empty(),
        notOffered(predicate(">", column("u8"), literal((short) -1, DataTypes.ShortType))));
    assertEquals(
        Optional.empty(),
        notOffered(predicate("=", column("u32"), literal(4_294_967_296L, DataTypes.LongType))));
    // Just outside each range, on both sides.
    assertEquals(
        Optional.empty(),
        notOffered(predicate("=", column("u16"), literal(65_536, DataTypes.IntegerType))));
    assertEquals(
        Optional.empty(),
        notOffered(predicate("=", column("u16"), literal(-1, DataTypes.IntegerType))));
    assertEquals(
        Optional.empty(),
        notOffered(predicate("=", column("u32"), literal(-1L, DataTypes.LongType))));
    assertEquals(
        Optional.empty(),
        notOffered(
            predicate(
                "=", column("u64"), literal(Decimal.apply(-1), DataTypes.createDecimalType(20, 0)))));
    assertEquals(
        Optional.empty(),
        notOffered(
            predicate(
                "=",
                column("u64"),
                literal(
                    Decimal.apply("18446744073709551616"), DataTypes.createDecimalType(20, 0)))));
  }

  @Test
  void textTypesOnlyInTheirCanonicalForm() throws Exception {
    assertEquals(
        "lt(t, time(37230123456))",
        offered(
            predicate(
                "<",
                column("t"),
                literal(UTF8String.fromString("10:20:30.123456"), DataTypes.StringType))));
    // As text, '10:20:30' is less than '10:20:30.000000', but as a time it is equal.
    assertEquals(
        Optional.empty(),
        notOffered(
            predicate(
                "=",
                column("t"),
                literal(UTF8String.fromString("10:20:30"), DataTypes.StringType))));
    assertEquals(
        Optional.empty(),
        notOffered(
            predicate(
                "=",
                column("t"),
                literal(UTF8String.fromString("24:00:00.000000"), DataTypes.StringType))));
    assertEquals(
        "equal(u, logical<uuid>(string: \"6f1e1c2a-0000-4000-8000-000000000001\"))",
        offered(
            predicate(
                "=",
                column("u"),
                literal(
                    UTF8String.fromString("6f1e1c2a-0000-4000-8000-000000000001"),
                    DataTypes.StringType))));
    assertEquals(
        Optional.empty(),
        notOffered(
            predicate(
                "=",
                column("u"),
                literal(
                    UTF8String.fromString("6F1E1C2A-0000-4000-8000-000000000001"),
                    DataTypes.StringType))));
    assertEquals(
        "equal(e, logical<enum>(string: \"pending\"))",
        offered(
            predicate(
                "=",
                column("e"),
                literal(UTF8String.fromString("pending"), DataTypes.StringType))));
    assertEquals(
        Optional.empty(),
        notOffered(
            predicate(
                "=", column("e"), literal(UTF8String.fromString("lost"), DataTypes.StringType))));
    assertEquals(
        "not_equal(j, logical<json>(string: \"{\\\"a\\\":1}\"))",
        offered(
            predicate(
                "<>",
                column("j"),
                literal(UTF8String.fromString("{\"a\":1}"), DataTypes.StringType))));
    assertEquals(
        "equal(y, logical<year>(i16: 2026))",
        offered(predicate("=", column("y"), literal((short) 2026, DataTypes.ShortType))));
  }

  @Test
  void comparisonsATypeDoesNotDefineAreNotOffered() {
    Predicate[] refused = {
      // Order of types whose order is not defined.
      predicate(
          "<",
          column("u"),
          literal(
              UTF8String.fromString("6f1e1c2a-0000-4000-8000-000000000001"), DataTypes.StringType)),
      predicate("<", column("e"), literal(UTF8String.fromString("pending"), DataTypes.StringType)),
      predicate(">", column("j"), literal(UTF8String.fromString("{}"), DataTypes.StringType)),
      predicate(">", column("y"), literal((short) 2026, DataTypes.ShortType)),
      // Types without comparisons.
      predicate(
          "=", column("tz"), literal(UTF8String.fromString("10:00:00+09"), DataTypes.StringType)),
      predicate(
          "=", column("neg"), literal(Decimal.apply(105000), DataTypes.createDecimalType(12, 0))),
      predicate("=", column("arr"), column("arr")),
      // Two columns of a type without comparisons, which needs no literal.
      predicate("=", column("tz"), column("tz")),
      // A literal of another type than the column's, which Spark would have cast.
      predicate("=", column("i32"), literal(42L, DataTypes.LongType)),
      predicate(
          "=", column("dec"), literal(Decimal.apply("10.5"), DataTypes.createDecimalType(3, 1))),
      // Two columns of different types.
      predicate("=", column("i32"), column("i64")),
      // A null literal.
      predicate("=", column("i32"), literal(null, DataTypes.IntegerType)),
      predicate(
          "IN",
          column("i32"),
          literal(1, DataTypes.IntegerType),
          literal(null, DataTypes.IntegerType)),
      // A field inside a struct, a function, and predicates outside the profile.
      predicate("=", Expressions.column("st.f"), literal(42L, DataTypes.LongType)),
      predicate(
          "STARTS_WITH", column("txt"), literal(UTF8String.fromString("te"), DataTypes.StringType)),
      predicate("ALWAYS_TRUE"),
      // A part that is not offered makes the whole predicate not offered, even under OR and NOT.
      predicate(
          "OR",
          predicate("=", column("i32"), literal(1, DataTypes.IntegerType)),
          predicate(
              "STARTS_WITH",
              column("txt"),
              literal(UTF8String.fromString("te"), DataTypes.StringType))),
      predicate(
          "NOT",
          predicate(
              "AND",
              predicate("=", column("i32"), literal(1, DataTypes.IntegerType)),
              predicate(
                  "=", column("tz"), literal(UTF8String.fromString("x"), DataTypes.StringType)))),
    };
    for (Predicate predicate : refused) {
      assertEquals(Optional.empty(), notOffered(predicate), predicate.toString());
    }
    // A column Spark does not see is not offered: its name is not among the columns.
    assertEquals(
        Optional.empty(), new Predicates(Map.of()).translate(predicate("IS_NULL", column("i32"))));
  }

  @Test
  void nullsAndBooleanStructure() throws Exception {
    assertEquals("is_null(arr)", offered(predicate("IS_NULL", column("arr"))));
    assertEquals("is_not_null(tz)", offered(predicate("IS_NOT_NULL", column("tz"))));
    assertEquals(
        "or(equal(i32, i32: 1), equal(i32, i32: 42))",
        offered(
            predicate(
                "IN",
                column("i32"),
                literal(1, DataTypes.IntegerType),
                literal(42, DataTypes.IntegerType))));
    assertEquals(
        "not(and(gt(i32, i32: 1), or(is_null(txt), lt(i64, i64: 0))))",
        offered(
            predicate(
                "NOT",
                predicate(
                    "AND",
                    predicate(">", column("i32"), literal(1, DataTypes.IntegerType)),
                    predicate(
                        "OR",
                        predicate("IS_NULL", column("txt")),
                        predicate("<", column("i64"), literal(0L, DataTypes.LongType)))))));
    // Null-safe equality is never null, so that NOT keeps its meaning.
    assertEquals(
        "and(is_not_null(i32), equal(i32, i32: 42))",
        offered(predicate("<=>", column("i32"), literal(42, DataTypes.IntegerType))));
    assertEquals(
        "is_null(i32)",
        offered(predicate("<=>", literal(null, DataTypes.IntegerType), column("i32"))));
    assertEquals(
        "or(and(is_null(i64), is_null(i64)), and(and(is_not_null(i64), is_not_null(i64)),"
            + " equal(i64, i64)))",
        offered(predicate("<=>", column("i64"), column("i64"))));
  }

  @Test
  void severalConditionsAreOneFilter() throws Exception {
    List<Predicate> offeredPredicates = new ArrayList<>();
    List<Expression> conditions =
        predicates.translateAll(
            new Predicate[] {
              predicate(">", column("i32"), literal(1, DataTypes.IntegerType)),
              predicate(
                  "STARTS_WITH",
                  column("txt"),
                  literal(UTF8String.fromString("te"), DataTypes.StringType)),
              predicate("IS_NOT_NULL", column("txt")),
            },
            offeredPredicates);
    assertEquals(2, conditions.size());
    assertEquals(
        List.of("i32 > 1", "txt IS NOT NULL"),
        offeredPredicates.stream().map(Object::toString).collect(Collectors.toList()));
    Plan offered = OfferedPlans.plan(VALUES, base, new int[] {3, 15}, conditions);
    PushdownResult.Planned planned =
        (PushdownResult.Planned) session.planPushdown(offered.toByteArray());
    try {
      Plan local = Plan.parseFrom(planned.localPlan().orElseThrow());
      assertEquals(
          "and(gt(i32, i32: 1), is_not_null(txt))",
          render(filter(local).getCondition(), functions(local)));
      assertEquals(List.of("i32", "txt"), local.getRelations(0).getRoot().getNamesList());
    } finally {
      planned.remoteExecution().close();
    }
  }

  /**
   * A long IN list or many filters are balanced trees of {@code or} and {@code and}, which the
   * library decodes: a chain of a few dozen nested calls exceeds its protobuf nesting limit, and
   * the plan would be {@code invalid request}. A condition deeper than the adapter allows is not
   * offered.
   */
  @Test
  void longConditionsStayWithinTheLibrarysNesting() throws Exception {
    org.apache.spark.sql.connector.expressions.Expression[] in =
        new org.apache.spark.sql.connector.expressions.Expression[1001];
    in[0] = column("i32");
    for (int i = 1; i < in.length; i++) {
      in[i] = literal(i, DataTypes.IntegerType);
    }
    Expression longIn = predicates.translate(predicate("IN", in)).orElseThrow();
    // 1,000 values: ten levels of `or` above the comparisons.
    assertEquals(11, OfferedPlans.depth(longIn));

    // As many filters as are offered, one of them as deep as allowed and with the deepest
    // literal, a logical type over a decimal.
    Predicate deep =
        predicate(
            "=",
            column("u64"),
            literal(Decimal.apply("18446744073709551615"), DataTypes.createDecimalType(20, 0)));
    for (int i = 1; i < Predicates.MAX_CONDITION_DEPTH; i++) {
      deep = predicate("NOT", deep);
    }
    Predicate[] many = new Predicate[Predicates.MAX_CONDITIONS + 10];
    many[0] = deep;
    many[1] = predicate("IN", in);
    for (int i = 2; i < many.length; i++) {
      many[i] = predicate("<>", column("i64"), literal((long) i, DataTypes.LongType));
    }
    List<Predicate> offeredPredicates = new ArrayList<>();
    List<Expression> conditions = predicates.translateAll(many, offeredPredicates);
    assertEquals(Predicates.MAX_CONDITIONS, conditions.size());
    assertEquals(Predicates.MAX_CONDITION_DEPTH, OfferedPlans.depth(conditions.get(0)));
    Plan offered = OfferedPlans.plan(VALUES, base, new int[] {3, 8}, conditions);
    PushdownResult result = session.planPushdown(offered.toByteArray());
    assertEquals(PushdownResult.Kind.PLANNED, result.kind(), result.toString());
    ((PushdownResult.Planned) result).remoteExecution().close();

    // One level deeper is not offered.
    assertEquals(Optional.empty(), notOffered(predicate("NOT", deep)));
  }
}
