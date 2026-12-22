package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.MetadataValues.column;
import static com.scalar.db.analytics.connector.MetadataValues.decimal;
import static com.scalar.db.analytics.connector.MetadataValues.enumeration;
import static com.scalar.db.analytics.connector.MetadataValues.field;
import static com.scalar.db.analytics.connector.MetadataValues.struct;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.AnalyticsType;
import com.scalar.db.analytics.connector.MetadataValues;
import com.scalar.db.analytics.connector.spark.OfferedPlans.Function;
import com.scalar.db.analytics.connector.spark.shaded.protobuf.Any;
import com.scalar.db.analytics.connector.spark.shaded.protobuf.ByteString;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Expression;
import com.scalar.db.analytics.connector.spark.shaded.substrait.ExtensionLeafRel;
import com.scalar.db.analytics.connector.spark.shaded.substrait.FilterRel;
import com.scalar.db.analytics.connector.spark.shaded.substrait.FunctionArgument;
import com.scalar.db.analytics.connector.spark.shaded.substrait.FunctionOption;
import com.scalar.db.analytics.connector.spark.shaded.substrait.NamedStruct;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Plan;
import com.scalar.db.analytics.connector.spark.shaded.substrait.PlanRel;
import com.scalar.db.analytics.connector.spark.shaded.substrait.ProjectRel;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Rel;
import com.scalar.db.analytics.connector.spark.shaded.substrait.RelCommon;
import com.scalar.db.analytics.connector.spark.shaded.substrait.RelRoot;
import com.scalar.db.analytics.connector.spark.shaded.substrait.SimpleExtensionDeclaration;
import com.scalar.db.analytics.connector.spark.shaded.substrait.SimpleExtensionURI;
import com.scalar.db.analytics.connector.spark.shaded.substrait.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.Test;

/**
 * Applying planned results built by hand: remote plans of every shape the adapter reads, local
 * plans with every expression it lowers or rejects, and results that break the contract. The test
 * Connector cannot produce most of these shapes: it plans only a bare read remotely.
 */
class LocalPlansTest {
  private static final List<String> BINDING = List.of("test", "t");

  private static final List<BaseColumn> BASE =
      BaseColumn.of(
          MetadataValues.table(
                  BINDING,
                  column("i", 1, AnalyticsType.INT),
                  column("t", 2, AnalyticsType.TEXT),
                  column("d", 3, AnalyticsType.DOUBLE),
                  column("n", 4, AnalyticsType.BIG_INT, false),
                  column("e", 5, enumeration("a", "b")),
                  column("w", 6, decimal(50, 2)),
                  column("s", 7, struct(field("f", AnalyticsType.INT, true))),
                  column("u", 8, AnalyticsType.UUID),
                  column("iv", 9, AnalyticsType.INTERVAL))
              .tableMetadata());

  private static final int I = 0;
  private static final int T = 1;
  private static final int D = 2;
  private static final int N = 3;
  private static final int E = 4;
  private static final int W = 5;
  private static final int S = 6;
  private static final int U = 7;
  private static final int IV = 8;

  private static List<BaseColumn> columns(int... positions) {
    List<BaseColumn> columns = new ArrayList<>();
    for (int position : positions) {
      columns.add(BASE.get(position));
    }
    return columns;
  }

  /** A remote plan of the offered shape: the base read, projected to {@code positions}. */
  private static byte[] remote(int... positions) {
    return OfferedPlans.plan(BINDING, BASE, positions.length == 0 ? null : positions, List.of())
        .toByteArray();
  }

  /**
   * Local plans over a remote output, declaring the functions under anchors that differ from the
   * offered plans', so that only the declarations tell which function an anchor is.
   */
  private static final class Local {
    final List<BaseColumn> remote;

    /** The anchor of each function: in reverse order, from 100 down. */
    static int anchor(Function function) {
      return 100 - function.ordinal();
    }

    static final int LOGICAL = 7;

    Local(List<BaseColumn> remote) {
      this.remote = remote;
    }

    Plan.Builder extensions(String comparisonUri) {
      Plan.Builder plan = Plan.newBuilder();
      plan.addExtensionUris(
          SimpleExtensionURI.newBuilder().setExtensionUriAnchor(11).setUri(comparisonUri));
      plan.addExtensionUris(
          SimpleExtensionURI.newBuilder()
              .setExtensionUriAnchor(12)
              .setUri(OfferedPlans.BOOLEAN_FUNCTIONS_URI));
      plan.addExtensionUris(
          SimpleExtensionURI.newBuilder()
              .setExtensionUriAnchor(13)
              .setUri(OfferedPlans.LOGICAL_TYPE_URN));
      for (Function function : Function.values()) {
        plan.addExtensions(
            SimpleExtensionDeclaration.newBuilder()
                .setExtensionFunction(
                    SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                        .setExtensionUriReference(function.uriAnchor == 1 ? 11 : 12)
                        .setFunctionAnchor(anchor(function))
                        .setName(function.signature)));
      }
      plan.addExtensions(
          SimpleExtensionDeclaration.newBuilder()
              .setExtensionType(
                  SimpleExtensionDeclaration.ExtensionType.newBuilder()
                      .setExtensionUriReference(13)
                      .setTypeAnchor(LOGICAL)
                      .setName("logical")));
      return plan;
    }

    Rel leaf() {
      return leaf(LocalPlans.offeredSchema(remote));
    }

    static Rel leaf(NamedStruct schema) {
      return Rel.newBuilder()
          .setExtensionLeaf(
              ExtensionLeafRel.newBuilder()
                  .setDetail(
                      Any.newBuilder()
                          .setTypeUrl(LocalPlans.REMOTE_RESULT_TYPE_URL)
                          .setValue(schema.toByteString())))
          .build();
    }

    /**
     * {@code Project(expressions, emit) -> Filter(condition)? -> RemoteResult}, named as {@code
     * requested}; no project when {@code emit} is null.
     */
    byte[] plan(
        List<BaseColumn> requested,
        Expression condition,
        List<Expression> expressions,
        int[] emit) {
      return plan(OfferedPlans.COMPARISON_FUNCTIONS_URI, requested, condition, expressions, emit);
    }

    byte[] plan(
        String comparisonUri,
        List<BaseColumn> requested,
        Expression condition,
        List<Expression> expressions,
        int[] emit) {
      Rel input = leaf();
      if (condition != null) {
        input =
            Rel.newBuilder()
                .setFilter(FilterRel.newBuilder().setInput(input).setCondition(condition))
                .build();
      }
      if (emit != null) {
        RelCommon.Emit.Builder mapping = RelCommon.Emit.newBuilder();
        Arrays.stream(emit).forEach(mapping::addOutputMapping);
        input =
            Rel.newBuilder()
                .setProject(
                    ProjectRel.newBuilder()
                        .setInput(input)
                        .addAllExpressions(expressions)
                        .setCommon(RelCommon.newBuilder().setEmit(mapping)))
                .build();
      }
      return extensions(comparisonUri)
          .addRelations(
              PlanRel.newBuilder()
                  .setRoot(
                      RelRoot.newBuilder()
                          .setInput(input)
                          .addAllNames(LocalPlans.names(requested))))
          .build()
          .toByteArray();
    }

    /** A filter over the remote output, selecting {@code requested} by their remote positions. */
    byte[] filter(Expression condition, List<BaseColumn> requested, int... selected) {
      return plan(requested, condition, List.of(), selected);
    }
  }

  private static Expression call(Function function, Expression... arguments) {
    Expression.ScalarFunction.Builder call =
        Expression.ScalarFunction.newBuilder()
            .setFunctionReference(Local.anchor(function))
            .setOutputType(
                Type.newBuilder()
                    .setBool(Type.Boolean.newBuilder().setNullability(OfferedPlans.required(false))));
    for (Expression argument : arguments) {
      call.addArguments(FunctionArgument.newBuilder().setValue(argument));
    }
    return Expression.newBuilder().setScalarFunction(call).build();
  }

  private static Expression ref(int position) {
    return OfferedPlans.field(position);
  }

  /** A literal as the adapter offers it for a Spark value, with the local plans' logical anchor. */
  private static Expression literal(AnalyticsType type, Object sparkValue) {
    Expression.Literal literal = Predicates.literal(type, sparkValue).orElseThrow();
    if (literal.hasUserDefined()) {
      literal =
          literal.toBuilder()
              .setUserDefined(literal.getUserDefined().toBuilder().setTypeReference(Local.LOGICAL))
              .build();
    }
    return Expression.newBuilder().setLiteral(literal).build();
  }

  private static Expression literal(Expression.Literal.Builder literal) {
    return Expression.newBuilder().setLiteral(literal).build();
  }

  private static LocalPlans.Applied apply(byte[] remote, byte[] local, List<BaseColumn> requested)
      throws LocalPlans.Rejected {
    return LocalPlans.apply(remote, Optional.ofNullable(local), BINDING, BASE, requested);
  }

  private static String rejected(byte[] remote, byte[] local, List<BaseColumn> requested) {
    return assertThrows(LocalPlans.Rejected.class, () -> apply(remote, local, requested))
        .getMessage();
  }

  private static String violation(byte[] remote, byte[] local, List<BaseColumn> requested) {
    return assertThrows(IllegalStateException.class, () -> apply(remote, local, requested))
        .getMessage();
  }

  /** A remote output of {@code d, i}: the local plan's references are positions in it. */
  @Test
  void localReferencesArePositionsInTheRemoteOutput() throws Exception {
    List<BaseColumn> remote = columns(D, I);
    Local local = new Local(remote);
    // i > 5, then d.
    LocalPlans.Applied applied =
        apply(
            remote(D, I),
            local.filter(
                call(Function.GREATER, ref(1), literal(AnalyticsType.INT, 5)), columns(D), 0),
            columns(D));
    assertEquals(List.of("d", "i"), LocalPlans.names(applied.remote));
    assertEquals(List.of("Project", "Filter"), applied.localOperators);
    assertTrue(Arrays.equals(new int[] {0, 1}, applied.program.columns()));
    LocalProgram.Bound bound =
        applied.program.bind(
            new ColumnVector[] {
              Vectors.of(DataTypes.DoubleType, 1.0, 2.0, 3.0, 4.0),
              Vectors.of(DataTypes.IntegerType, 4, 6, null, 7)
            });
    assertEquals(2, bound.select(4));
    assertEquals(2.0, bound.outputs[0].getDouble(0));
    assertEquals(4.0, bound.outputs[0].getDouble(1));
  }

  /**
   * A remote projection's emit chooses the stream columns: its two expressions in reverse order, or
   * a column of its input and an expression. The SDK emits every expression in order, so only a
   * hand-built plan shows the difference.
   */
  @Test
  void theRemoteProjectionsEmitChoosesTheStreamColumns() throws Exception {
    int width = BASE.size();
    for (int[] emit : new int[][] {{width + 1, width}, {N, width}}) {
      byte[] remote = withRootEmit(remote(I, N), List.of("n", "i"), emit);
      // i > 5, then i.
      LocalPlans.Applied applied =
          apply(
              remote,
              new Local(columns(N, I))
                  .filter(
                      call(Function.GREATER, ref(1), literal(AnalyticsType.INT, 5)), columns(I), 1),
              columns(I));
      assertEquals(List.of("n", "i"), LocalPlans.names(applied.remote));
      assertEquals(AnalyticsType.BIG_INT, applied.remote.get(0).type);
      assertEquals(AnalyticsType.INT, applied.remote.get(1).type);
      LocalProgram.Bound bound =
          applied.program.bind(
              new ColumnVector[] {
                Vectors.of(DataTypes.LongType, 1L, 2L), Vectors.of(DataTypes.IntegerType, 4, 6)
              });
      assertEquals(1, bound.select(2));
      assertEquals(6, bound.outputs[0].getInt(0));
    }
  }

  /** A plan whose root projection has the given emit, and the root the given names. */
  private static byte[] withRootEmit(byte[] bytes, List<String> names, int... mapping)
      throws Exception {
    Plan plan = Plan.parseFrom(bytes);
    RelRoot root = plan.getRelations(0).getRoot();
    RelCommon.Emit.Builder emit = RelCommon.Emit.newBuilder();
    Arrays.stream(mapping).forEach(emit::addOutputMapping);
    Rel input = root.getInput();
    Rel projected =
        input.toBuilder()
            .setProject(
                input.getProject().toBuilder().setCommon(RelCommon.newBuilder().setEmit(emit)))
            .build();
    return plan.toBuilder()
        .setRelations(
            0,
            PlanRel.newBuilder()
                .setRoot(root.toBuilder().setInput(projected).clearNames().addAllNames(names)))
        .build()
        .toByteArray();
  }

  @Test
  void theRemoteRootNamesTheStreamColumns() throws Exception {
    Plan renamed = Plan.parseFrom(remote(D, I));
    RelRoot root = renamed.getRelations(0).getRoot().toBuilder().clearNames().addNames("x").addNames("y").build();
    byte[] remote = renamed.toBuilder().setRelations(0, PlanRel.newBuilder().setRoot(root)).build().toByteArray();
    List<BaseColumn> output = List.of(BASE.get(D).named("x"), BASE.get(I).named("y"));
    LocalPlans.Applied applied =
        apply(remote, new Local(output).filter(null, columns(I), 1), columns(I));
    assertEquals(List.of("x", "y"), LocalPlans.names(applied.remote));
    // The remote result must name them so too.
    violation(remote, new Local(columns(D, I)).filter(null, columns(I), 1), columns(I));
  }

  @Test
  void aCompleteResultIsTheRequestedColumns() throws Exception {
    LocalPlans.Applied applied = apply(remote(T, I), null, columns(T, I));
    assertEquals(List.of(), applied.localOperators);
    assertNull(applied.program.filter);
    LocalProgram.Bound bound =
        applied.program.bind(
            new ColumnVector[] {
              Vectors.of(DataTypes.StringType, "x"), Vectors.of(DataTypes.IntegerType, 3)
            });
    assertEquals(1, bound.select(1));
    assertEquals("x", bound.outputs[0].getUTF8String(0).toString());
    assertEquals(3, bound.outputs[1].getInt(0));
    // The whole base schema, without a projection.
    List<BaseColumn> typed = columns(I, T, D, N);
    assertEquals(
        typed,
        LocalPlans.apply(
                OfferedPlans.plan(BINDING, typed, null, List.of()).toByteArray(),
                Optional.empty(),
                BINDING,
                typed,
                typed)
            .remote);
    violation(remote(T, I), null, columns(I, T));
    violation(remote(T), null, columns(T, I));
  }

  @Test
  void aProjectionSelectsAndOrdersItsInputsAndExpressions() throws Exception {
    List<BaseColumn> remote = columns(I, T, N);
    Local local = new Local(remote);
    // Inputs: i, t, n, then the expressions t, i: output t (an expression), n (an input), i.
    LocalPlans.Applied applied =
        apply(
            remote(I, T, N),
            local.plan(columns(T, N, I), null, List.of(ref(1), ref(0)), new int[] {3, 2, 4}),
            columns(T, N, I));
    assertEquals(List.of("Project"), applied.localOperators);
    LocalProgram.Bound bound =
        applied.program.bind(
            new ColumnVector[] {
              Vectors.of(DataTypes.IntegerType, 1, 2),
              Vectors.of(DataTypes.StringType, "a", "b"),
              Vectors.of(DataTypes.LongType, 10L, 20L)
            });
    assertEquals(2, bound.select(2));
    assertEquals("b", bound.outputs[0].getUTF8String(1).toString());
    assertEquals(20L, bound.outputs[1].getLong(1));
    assertEquals(2, bound.outputs[2].getInt(1));
    // An output may also be a literal, or a Boolean expression, of the requested type.
    LocalPlans.Applied constant =
        apply(
            remote(I, T, N),
            local.plan(columns(N), null, List.of(literal(AnalyticsType.BIG_INT, 9L)), new int[] {3}),
            columns(N));
    LocalProgram.Bound literal =
        constant.program.bind(new ColumnVector[3]);
    assertEquals(9L, literal.outputs[0].getLong(0));
  }

  /** Each literal the adapter offers, lowered back, compares with the column as its type does. */
  @Test
  void eachOfferedLiteralComparesAsItsType() throws Exception {
    Object[][] cases = {
      // type, value, a smaller value
      {AnalyticsType.BOOLEAN, true, false},
      {AnalyticsType.BYTE, (byte) 7, (byte) -1},
      {AnalyticsType.SMALL_INT, (short) 300, (short) -300},
      {AnalyticsType.INT, 42, Integer.MIN_VALUE},
      {AnalyticsType.BIG_INT, Long.MAX_VALUE, 0L},
      {AnalyticsType.UNSIGNED_BYTE, (short) 255, (short) 7},
      {AnalyticsType.UNSIGNED_SMALL_INT, 65535, 7},
      {AnalyticsType.UNSIGNED_INT, 4294967295L, 7L},
      {
        AnalyticsType.UNSIGNED_BIG_INT,
        Decimal.apply(new BigDecimal("18446744073709551615"), 20, 0),
        Decimal.apply(new BigDecimal("7"), 20, 0)
      },
      {AnalyticsType.FLOAT, Float.NaN, Float.POSITIVE_INFINITY},
      {AnalyticsType.DOUBLE, 2.5, -0.0},
      {decimal(10, 2), Decimal.apply(new BigDecimal("10.50"), 10, 2), Decimal.apply(new BigDecimal("-3.25"), 10, 2)},
      {
        decimal(38, 0),
        Decimal.apply(new BigDecimal("99999999999999999999999999999999999999"), 38, 0),
        Decimal.apply(new BigDecimal("-1"), 38, 0)
      },
      {AnalyticsType.TEXT, UTF8String.fromString("text"), UTF8String.fromString("tex")},
      {AnalyticsType.BLOB, new byte[] {(byte) 0x80}, new byte[] {0x7f, 0x7f}},
      {AnalyticsType.DATE, 20000, -1},
      {
        AnalyticsType.TIME,
        UTF8String.fromString("23:59:59.999999"),
        UTF8String.fromString("09:00:00.000000")
      },
      {AnalyticsType.TIMESTAMP, 1_767_349_230_000_000L, -1L},
      {AnalyticsType.TIMESTAMP_TZ, 1_767_349_230_000_000L, -1L},
      {AnalyticsType.DURATION, 90_061_000_001L, -5L},
    };
    for (Object[] c : cases) {
      AnalyticsType type = (AnalyticsType) c[0];
      DataType sparkType = SparkTypes.of(type).orElseThrow();
      List<BaseColumn> remote =
          BaseColumn.of(
              MetadataValues.table(BINDING, column("c", 1, type)).tableMetadata());
      ColumnVector values = Vectors.of(sparkType, c[1], c[2], null);
      for (Object[] expected :
          new Object[][] {
            {Function.EQUAL, Arrays.asList(true, false, null)},
            {Function.NOT_EQUAL, Arrays.asList(false, true, null)},
            {Function.LESS, Arrays.asList(false, true, null)},
            {Function.LESS_OR_EQUAL, Arrays.asList(true, true, null)},
            {Function.GREATER, Arrays.asList(false, false, null)},
            {Function.GREATER_OR_EQUAL, Arrays.asList(true, false, null)},
          }) {
        byte[] local =
            new Local(remote)
                .filter(call((Function) expected[0], ref(0), literal(type, c[1])), remote, 0);
        LocalPlans.Applied applied =
            LocalPlans.apply(
                OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray(),
                Optional.of(local),
                BINDING,
                remote,
                remote);
        assertEquals(
            expected[1],
            Vectors.evaluate(applied.program.filter, 3, values),
            type + " " + expected[0]);
      }
      // The literal on the left compares the other way round.
      byte[] reversed =
          new Local(remote)
              .filter(call(Function.LESS, literal(type, c[1]), ref(0)), remote, 0);
      LocalPlans.Applied applied =
          LocalPlans.apply(
              OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray(),
              Optional.of(reversed),
              BINDING,
              remote,
              remote);
      assertEquals(
          Arrays.asList(false, false, null),
          Vectors.evaluate(applied.program.filter, 3, values),
          type + " reversed");
    }
  }

  @Test
  void equalityOnlyTypesCompareTheirText() throws Exception {
    Object[][] cases = {
      {AnalyticsType.UUID, "6f1e1c2a-0000-4000-8000-000000000001", "6f1e1c2a-0000-4000-8000-000000000002"},
      {enumeration("pending", "done"), "pending", "done"},
      {AnalyticsType.JSON, "{\"a\":1}", "{\"a\": 1}"},
      {AnalyticsType.YEAR, (short) 2026, (short) 1999},
    };
    for (Object[] c : cases) {
      AnalyticsType type = (AnalyticsType) c[0];
      DataType sparkType = SparkTypes.of(type).orElseThrow();
      Object value = c[1] instanceof String ? UTF8String.fromString((String) c[1]) : c[1];
      Object other = c[2] instanceof String ? UTF8String.fromString((String) c[2]) : c[2];
      List<BaseColumn> remote =
          BaseColumn.of(MetadataValues.table(BINDING, column("c", 1, type)).tableMetadata());
      byte[] remotePlan = OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray();
      byte[] local =
          new Local(remote).filter(call(Function.NOT_EQUAL, ref(0), literal(type, value)), remote, 0);
      LocalPlans.Applied applied =
          LocalPlans.apply(remotePlan, Optional.of(local), BINDING, remote, remote);
      assertEquals(
          Arrays.asList(false, true, null),
          Vectors.evaluate(applied.program.filter, 3, Vectors.of(sparkType, value, other, null)),
          type.toString());
      // Their order is not defined.
      byte[] ordered =
          new Local(remote).filter(call(Function.LESS, ref(0), literal(type, value)), remote, 0);
      assertThrows(
          LocalPlans.Rejected.class,
          () -> LocalPlans.apply(remotePlan, Optional.of(ordered), BINDING, remote, remote));
    }
  }

  @Test
  void nullLiteralsAndNullChecks() throws Exception {
    List<BaseColumn> remote = columns(I, S);
    Local local = new Local(remote);
    Expression nullInt =
        literal(
            Expression.Literal.newBuilder()
                .setNull(
                    Type.newBuilder()
                        .setI32(Type.I32.newBuilder().setNullability(OfferedPlans.required(true)))));
    ColumnVector i = Vectors.of(DataTypes.IntegerType, 1, null);
    ColumnVector[] columns = {i, null};
    LocalPlans.Applied equalNull =
        apply(remote(I, S), local.filter(call(Function.EQUAL, ref(0), nullInt), columns(I), 0), columns(I));
    assertEquals(Arrays.asList(null, null), Vectors.evaluate(equalNull.program.filter, 2, columns));
    // IS NULL of any column, nested ones included, is never null.
    LocalPlans.Applied isNull =
        apply(remote(I, S), local.filter(call(Function.IS_NULL, ref(1)), columns(I), 0), columns(I));
    ColumnVector s = Vectors.of(DataTypes.IntegerType, 5, null);
    assertEquals(Arrays.asList(false, true), Vectors.evaluate(isNull.program.filter, 2, i, s));
    LocalPlans.Applied isNotNull =
        apply(
            remote(I, S),
            local.filter(call(Function.IS_NOT_NULL, ref(0)), columns(I), 0),
            columns(I));
    assertEquals(Arrays.asList(true, false), Vectors.evaluate(isNotNull.program.filter, 2, columns));
    // A null of another type.
    Expression nullText =
        literal(
            Expression.Literal.newBuilder()
                .setNull(Type.newBuilder().setString(Type.String.getDefaultInstance())));
    rejected(
        remote(I, S), local.filter(call(Function.EQUAL, ref(0), nullText), columns(I), 0), columns(I));
  }

  @Test
  void booleanFunctionsFollowThreeValuedLogic() throws Exception {
    List<BaseColumn> remote = columns(I, N);
    Local local = new Local(remote);
    // i = 1 AND NOT (n = 2), i = 1 OR n = 2
    Expression a = call(Function.EQUAL, ref(0), literal(AnalyticsType.INT, 1));
    Expression b = call(Function.EQUAL, ref(1), literal(AnalyticsType.BIG_INT, 2L));
    ColumnVector i = Vectors.of(DataTypes.IntegerType, 1, 1, 0, null, null);
    ColumnVector n = Vectors.of(DataTypes.LongType, 3L, 2L, 3L, 3L, 2L);
    LocalPlans.Applied and =
        apply(remote(I, N), local.filter(call(Function.AND, a, call(Function.NOT, b)), columns(I), 0), columns(I));
    assertEquals(
        Arrays.asList(true, false, false, null, false), Vectors.evaluate(and.program.filter, 5, i, n));
    LocalPlans.Applied or =
        apply(remote(I, N), local.filter(call(Function.OR, a, b), columns(I), 0), columns(I));
    assertEquals(
        Arrays.asList(true, true, false, null, true), Vectors.evaluate(or.program.filter, 5, i, n));
    // Boolean literals are Boolean operands.
    LocalPlans.Applied literalOperand =
        apply(
            remote(I, N),
            local.filter(call(Function.AND, a, literal(AnalyticsType.BOOLEAN, true)), columns(I), 0),
            columns(I));
    assertEquals(
        Arrays.asList(true, true, false, null, null),
        Vectors.evaluate(literalOperand.program.filter, 5, i, n));
  }

  @Test
  void whatTheAdapterDoesNotRunRejectsTheResult() {
    List<BaseColumn> remote = columns(I, T, D, E, W, S, U, IV);
    byte[] remotePlan = remote(I, T, D, E, W, S, U, IV);
    Local local = new Local(remote);
    List<BaseColumn> out = columns(I);
    Expression one = literal(AnalyticsType.INT, 1);
    Expression[] conditions = {
      // An operator of another type, an undeclared function, and a cast.
      call(Function.LESS, ref(3), literal(enumeration("a", "b"), UTF8String.fromString("a"))),
      Expression.newBuilder()
          .setScalarFunction(
              Expression.ScalarFunction.newBuilder()
                  .setFunctionReference(5000)
                  .addArguments(FunctionArgument.newBuilder().setValue(ref(0))))
          .build(),
      Expression.newBuilder()
          .setCast(Expression.Cast.newBuilder().setInput(ref(0)))
          .build(),
      // Options, which may change a function's meaning.
      call(Function.EQUAL, ref(0), one).toBuilder()
          .setScalarFunction(
              call(Function.EQUAL, ref(0), one).getScalarFunction().toBuilder()
                  .addOptions(FunctionOption.newBuilder().setName("nan_equality")))
          .build(),
      // Two literals, which have no column to type them.
      call(Function.EQUAL, one, one),
      // Comparisons of types it does not compare, or with different types.
      call(Function.EQUAL, ref(7), ref(7)),
      call(Function.EQUAL, ref(0), ref(2)),
      call(Function.EQUAL, ref(5), ref(5)),
      // A column Spark has no type for.
      call(Function.IS_NULL, ref(4)),
      // A field inside a column.
      call(
          Function.IS_NULL,
          Expression.newBuilder()
              .setSelection(
                  Expression.FieldReference.newBuilder()
                      .setDirectReference(
                          Expression.ReferenceSegment.newBuilder()
                              .setStructField(
                                  Expression.ReferenceSegment.StructField.newBuilder()
                                      .setField(5)
                                      .setChild(
                                          Expression.ReferenceSegment.newBuilder()
                                              .setStructField(
                                                  Expression.ReferenceSegment.StructField
                                                      .newBuilder()
                                                      .setField(0)))))
                      .setRootReference(
                          Expression.FieldReference.RootReference.getDefaultInstance()))
              .build()),
      // Literals that are not values of their column's type.
      call(Function.EQUAL, ref(3), literal(enumeration("a", "b", "c"), UTF8String.fromString("c"))),
      call(
          Function.EQUAL,
          ref(6),
          literal(
              Expression.Literal.newBuilder()
                  .setUserDefined(
                      Predicates.literal(
                              AnalyticsType.UUID,
                              UTF8String.fromString("6f1e1c2a-0000-4000-8000-000000000001"))
                          .orElseThrow()
                          .getUserDefined()
                          .toBuilder()
                          .setTypeReference(Local.LOGICAL)
                          .setStruct(
                              Expression.Literal.Struct.newBuilder()
                                  .addFields(
                                      Expression.Literal.newBuilder()
                                          .setString("6F1E1C2A-0000-4000-8000-000000000001")))))),
      call(Function.EQUAL, ref(0), literal(Expression.Literal.newBuilder().setI64(1))),
      call(Function.EQUAL, ref(1), literal(Expression.Literal.newBuilder().setI32(1))),
      // An argument that is not a value.
      Expression.newBuilder()
          .setScalarFunction(
              call(Function.IS_NULL, ref(0)).getScalarFunction().toBuilder()
                  .setArguments(0, FunctionArgument.newBuilder().setEnum("x")))
          .build(),
      // Another number of arguments.
      call(Function.NOT, call(Function.IS_NULL, ref(0)), call(Function.IS_NULL, ref(0))),
      // A Boolean function of another type.
      call(Function.NOT, ref(0)),
    };
    for (Expression condition : conditions) {
      rejected(remotePlan, local.filter(condition, out, 0), out);
    }
    // A function of the same name under another URI.
    rejected(
        remotePlan,
        local.plan(
            "https://example.com/functions_comparison.yaml",
            out,
            call(Function.EQUAL, ref(0), one),
            List.of(),
            new int[] {0}),
        out);
    // A null for a column that has none.
    List<BaseColumn> n = columns(N);
    Expression nullLong =
        literal(
            Expression.Literal.newBuilder()
                .setNull(Type.newBuilder().setI64(Type.I64.newBuilder())));
    rejected(
        remote(N), new Local(n).plan(n, null, List.of(nullLong), new int[] {1}), n);
  }

  @Test
  void aRemotePlanTheAdapterDoesNotReadRejectsTheResult() throws Exception {
    Plan projected = Plan.parseFrom(remote(I));
    Rel project = projected.getRelations(0).getRoot().getInput();
    // A remote projection that computes its column.
    Plan computed =
        projected.toBuilder()
            .setRelations(
                0,
                PlanRel.newBuilder()
                    .setRoot(
                        projected.getRelations(0).getRoot().toBuilder()
                            .setInput(
                                project.toBuilder()
                                    .setProject(
                                        project.getProject().toBuilder()
                                            .setExpressions(0, literal(AnalyticsType.INT, 1))))))
            .build();
    assertTrue(rejected(computed.toByteArray(), null, columns(I)).contains("computes"));
    // Another table, and another base schema.
    rejected(
        OfferedPlans.plan(List.of("test", "other"), BASE, new int[] {0}, List.of()).toByteArray(),
        null,
        columns(I));
    rejected(
        OfferedPlans.plan(BINDING, columns(I, T), new int[] {0}, List.of()).toByteArray(),
        null,
        columns(I));
    // A read with an embedded filter.
    Rel read = project.getProject().getInput();
    Plan embedded =
        projected.toBuilder()
            .setRelations(
                0,
                PlanRel.newBuilder()
                    .setRoot(
                        projected.getRelations(0).getRoot().toBuilder()
                            .setInput(
                                project.toBuilder()
                                    .setProject(
                                        project.getProject().toBuilder()
                                            .setInput(
                                                read.toBuilder()
                                                    .setRead(
                                                        read.getRead().toBuilder()
                                                            .setFilter(
                                                                call(
                                                                    Function.IS_NULL,
                                                                    ref(0)))))))))
            .build();
    rejected(embedded.toByteArray(), null, columns(I));
    // A remote filter is the Connector's: the output is the read's.
    byte[] filtered =
        OfferedPlans.plan(
                BINDING,
                BASE,
                new int[] {0},
                List.of(OfferedPlans.call(Function.IS_NULL, ref(0))))
            .toByteArray();
    assertEquals(List.of("i"), LocalPlans.names(apply(filtered, null, columns(I)).remote));
  }

  @Test
  void aResultThatBreaksTheContractFailsTheQuery() {
    List<BaseColumn> remote = columns(I, T);
    byte[] remotePlan = remote(I, T);
    Local local = new Local(remote);
    // Not a plan.
    violation(new byte[] {(byte) 0xff, 1}, null, columns(I));
    violation(remotePlan, new byte[] {(byte) 0xff, 1}, columns(I));
    // The output names, or a type, differ from the requested columns.
    violation(remotePlan, local.filter(null, columns(T), 0), columns(T));
    violation(remotePlan, local.plan(columns(I), null, List.of(ref(1)), new int[] {2}), columns(I));
    violation(remotePlan, local.filter(null, columns(I), 0, 1), columns(I));
    // A reference outside the remote output, and a projection outside its input.
    violation(remotePlan, local.filter(call(Function.IS_NULL, ref(2)), columns(I), 0), columns(I));
    violation(remotePlan, local.filter(null, columns(I), 5), columns(I));
    // An output of the requested type under another name.
    violation(
        remotePlan, local.filter(null, List.of(BASE.get(I).named("x")), 0), columns(I));
    // A filter that is not Boolean.
    violation(remotePlan, local.filter(ref(0), columns(I), 0), columns(I));
    // The remote result is not the remote output.
    violation(remotePlan, new Local(columns(T, I)).filter(null, columns(I), 1), columns(I));
  }

  @Test
  void aLocalPlanMustBeOverTheRemoteResult() throws Exception {
    List<BaseColumn> remote = columns(I);
    Plan local = Plan.parseFrom(new Local(remote).filter(null, remote, 0));
    Rel project = local.getRelations(0).getRoot().getInput();
    Rel otherLeaf =
        project.toBuilder()
            .setProject(
                project.getProject().toBuilder()
                    .setInput(
                        Rel.newBuilder()
                            .setExtensionLeaf(
                                ExtensionLeafRel.newBuilder()
                                    .setDetail(
                                        Any.newBuilder()
                                            .setTypeUrl("urn:example:other")
                                            .setValue(ByteString.EMPTY)))))
            .build();
    byte[] plan =
        local.toBuilder()
            .setRelations(
                0,
                PlanRel.newBuilder()
                    .setRoot(local.getRelations(0).getRoot().toBuilder().setInput(otherLeaf)))
            .build()
            .toByteArray();
    violation(remote(I), plan, remote);
  }

  /** Literals are checked against their type: a value outside it rejects the result. */
  @Test
  @SuppressWarnings("deprecation") // The library writes Duration literals in microseconds.
  void literalsOutsideTheirTypeRejectTheResult() throws Exception {
    List<BaseColumn> remote =
        BaseColumn.of(
            MetadataValues.table(
                    BINDING,
                    column("u8", 1, AnalyticsType.UNSIGNED_BYTE),
                    column("tm", 2, AnalyticsType.TIME),
                    column("en", 3, enumeration("a", "b")),
                    column("du", 4, AnalyticsType.DURATION),
                    column("dc", 5, decimal(4, 2)))
                .tableMetadata());
    byte[] remotePlan = OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray();
    Local local = new Local(remote);
    Expression u8 = literal(AnalyticsType.UNSIGNED_BYTE, (short) 7);
    Expression en = literal(enumeration("a", "b"), UTF8String.fromString("a"));
    Expression[] outside = {
      // An unsigned byte of 256 or -1, in its carrier.
      withCarrier(u8, Expression.Literal.newBuilder().setI16(256)),
      withCarrier(u8, Expression.Literal.newBuilder().setI16(-1)),
      // A time of 24:00, and a time of another precision.
      literal(
          Expression.Literal.newBuilder()
              .setPrecisionTime(
                  Expression.Literal.PrecisionTime.newBuilder()
                      .setPrecision(6)
                      .setValue(86_400_000_000L))),
      literal(
          Expression.Literal.newBuilder()
              .setPrecisionTime(
                  Expression.Literal.PrecisionTime.newBuilder().setPrecision(3).setValue(1))),
      // A label of the enum's type that is not a member.
      withCarrier(en, Expression.Literal.newBuilder().setString("c")),
      // A duration beyond a long of microseconds.
      literal(
          Expression.Literal.newBuilder()
              .setIntervalDayToSecond(
                  Expression.Literal.IntervalDayToSecond.newBuilder()
                      .setDays(Integer.MAX_VALUE)
                      .setPrecision(6))),
      // A decimal of another precision, and one of more digits than its precision.
      literal(
          Expression.Literal.newBuilder()
              .setDecimal(
                  Expression.Literal.Decimal.newBuilder()
                      .setPrecision(5)
                      .setScale(2)
                      .setValue(ByteString.copyFrom(new byte[16])))),
      literal(
          Expression.Literal.newBuilder()
              .setDecimal(
                  Expression.Literal.Decimal.newBuilder()
                      .setPrecision(4)
                      .setScale(2)
                      .setValue(
                          ByteString.copyFrom(
                              new byte[] {0x10, 0x27, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})))),
    };
    int[] columnOf = {0, 0, 1, 1, 2, 3, 4, 4};
    for (int i = 0; i < outside.length; i++) {
      byte[] plan =
          local.filter(call(Function.EQUAL, ref(columnOf[i]), outside[i]), remote, 0, 1, 2, 3, 4);
      assertThrows(
          LocalPlans.Rejected.class,
          () -> LocalPlans.apply(remotePlan, Optional.of(plan), BINDING, remote, remote),
          "literal " + i);
    }
    // The deprecated microseconds form of a duration, which the library writes: 3 s and 1 µs.
    Expression micros =
        literal(
            Expression.Literal.newBuilder()
                .setIntervalDayToSecond(
                    Expression.Literal.IntervalDayToSecond.newBuilder()
                        .setSeconds(3)
                        .setMicroseconds(1)));
    LocalPlans.Applied applied =
        LocalPlans.apply(
            remotePlan,
            Optional.of(
                local.filter(call(Function.EQUAL, ref(3), micros), remote, 0, 1, 2, 3, 4)),
            BINDING,
            remote,
            remote);
    ColumnVector du = Vectors.of(SparkTypes.of(AnalyticsType.DURATION).orElseThrow(), 3_000_001L, 3_000_000L);
    assertEquals(
        Arrays.asList(true, false),
        Vectors.evaluate(applied.program.filter, 2, null, null, null, du, null));
    // 9999 hundredths is the largest Decimal(4, 2).
    Expression largest =
        literal(
            Expression.Literal.newBuilder()
                .setDecimal(
                    Expression.Literal.Decimal.newBuilder()
                        .setPrecision(4)
                        .setScale(2)
                        .setValue(
                            ByteString.copyFrom(
                                new byte[] {0x0f, 0x27, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}))));
    LocalPlans.Applied decimal =
        LocalPlans.apply(
            remotePlan,
            Optional.of(local.filter(call(Function.EQUAL, ref(4), largest), remote, 0, 1, 2, 3, 4)),
            BINDING,
            remote,
            remote);
    ColumnVector dc =
        Vectors.of(
            DataTypes.createDecimalType(4, 2),
            Decimal.apply(new BigDecimal("99.99"), 4, 2),
            Decimal.apply(new BigDecimal("-99.99"), 4, 2));
    assertEquals(
        Arrays.asList(true, false),
        Vectors.evaluate(decimal.program.filter, 2, null, null, null, null, dc));
  }

  /** An output that may be null is rejected for a requested column without nulls. */
  @Test
  void anOutputThatMayBeNullNeedsANullableColumn() throws Exception {
    List<BaseColumn> remote =
        BaseColumn.of(
            MetadataValues.table(
                    BINDING,
                    column("x", 1, AnalyticsType.INT),
                    column("y", 2, AnalyticsType.INT, false),
                    column("p", 3, AnalyticsType.BOOLEAN, false),
                    column("q", 4, AnalyticsType.BOOLEAN))
                .tableMetadata());
    byte[] remotePlan = OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray();
    Local local = new Local(remote);
    List<BaseColumn> y = List.of(remote.get(1));
    List<BaseColumn> p = List.of(remote.get(2));
    Object[][] cases = {
      // requested, output expression, whether it may be null
      {y, ref(0), true},
      {y, ref(1), false},
      {p, call(Function.GREATER, ref(0), literal(AnalyticsType.INT, 1)), true},
      {p, call(Function.GREATER, ref(1), literal(AnalyticsType.INT, 1)), false},
      {p, call(Function.AND, ref(2), ref(3)), true},
      {p, call(Function.OR, ref(3), ref(2)), true},
      {p, call(Function.AND, ref(2), ref(2)), false},
      {p, call(Function.NOT, ref(3)), true},
      {p, call(Function.NOT, ref(2)), false},
      {p, call(Function.IS_NULL, ref(0)), false},
    };
    for (Object[] c : cases) {
      @SuppressWarnings("unchecked")
      List<BaseColumn> requested = (List<BaseColumn>) c[0];
      byte[] plan = local.plan(requested, null, List.of((Expression) c[1]), new int[] {4});
      if ((Boolean) c[2]) {
        assertThrows(
            LocalPlans.Rejected.class,
            () -> LocalPlans.apply(remotePlan, Optional.of(plan), BINDING, remote, requested),
            c[1].toString());
      } else {
        LocalPlans.apply(remotePlan, Optional.of(plan), BINDING, remote, requested);
      }
    }
  }

  /** A literal not of its operand's exact type rejects the result. */
  @Test
  void literalsOfAnotherTypeRejectTheResult() throws Exception {
    List<BaseColumn> remote =
        BaseColumn.of(
            MetadataValues.table(
                    BINDING,
                    column("ts", 1, AnalyticsType.TIMESTAMP),
                    column("tz", 2, AnalyticsType.TIMESTAMP_TZ),
                    column("du", 3, AnalyticsType.DURATION),
                    column("u16", 4, AnalyticsType.UNSIGNED_SMALL_INT),
                    column("u32", 5, AnalyticsType.UNSIGNED_INT),
                    column("i8", 6, AnalyticsType.BYTE),
                    column("i16", 7, AnalyticsType.SMALL_INT),
                    column("en", 8, enumeration("a", "b")),
                    column("dc", 9, decimal(4, 2)),
                    column("i", 10, AnalyticsType.INT))
                .tableMetadata());
    byte[] remotePlan = OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray();
    Local local = new Local(remote);
    Expression en = literal(enumeration("a", "b"), UTF8String.fromString("a"));
    Object[][] cases = {
      // column, literal
      {
        0,
        literal(
            Expression.Literal.newBuilder()
                .setPrecisionTimestamp(
                    Expression.Literal.PrecisionTimestamp.newBuilder().setPrecision(3).setValue(1)))
      },
      {
        1,
        literal(
            Expression.Literal.newBuilder()
                .setPrecisionTimestampTz(
                    Expression.Literal.PrecisionTimestamp.newBuilder().setPrecision(3).setValue(1)))
      },
      {
        2,
        literal(
            Expression.Literal.newBuilder()
                .setIntervalDayToSecond(
                    Expression.Literal.IntervalDayToSecond.newBuilder()
                        .setPrecision(9)
                        .setSubseconds(1)))
      },
      {
        3,
        withCarrier(
            literal(AnalyticsType.UNSIGNED_SMALL_INT, 7),
            Expression.Literal.newBuilder().setI32(65536))
      },
      {
        4,
        withCarrier(
            literal(AnalyticsType.UNSIGNED_INT, 7L),
            Expression.Literal.newBuilder().setI64(4294967296L))
      },
      {5, literal(Expression.Literal.newBuilder().setI8(128))},
      {5, literal(Expression.Literal.newBuilder().setI8(-129))},
      {6, literal(Expression.Literal.newBuilder().setI16(32768))},
      // A member of another enum type.
      {7, literal(enumeration("a", "b", "c"), UTF8String.fromString("a"))},
      // A user-defined type that is not the declared logical.
      {
        7,
        literal(
            en.getLiteral().toBuilder()
                .setUserDefined(en.getLiteral().getUserDefined().toBuilder().setTypeReference(99)))
      },
      // A decimal of another scale, and one whose value is not 16 bytes.
      {
        8,
        literal(
            Expression.Literal.newBuilder()
                .setDecimal(decimalLiteral(java.math.BigInteger.ONE, 4, 1)))
      },
      {
        8,
        literal(
            Expression.Literal.newBuilder()
                .setDecimal(
                    Expression.Literal.Decimal.newBuilder()
                        .setPrecision(4)
                        .setScale(2)
                        .setValue(ByteString.copyFrom(new byte[8]))))
      },
      // A literal of a type variation.
      {9, literal(Expression.Literal.newBuilder().setI32(1).setTypeVariationReference(1))},
    };
    int[] all = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    for (int i = 0; i < cases.length; i++) {
      byte[] plan =
          local.filter(
              call(Function.EQUAL, ref((Integer) cases[i][0]), (Expression) cases[i][1]),
              remote,
              all);
      assertThrows(
          LocalPlans.Rejected.class,
          () -> LocalPlans.apply(remotePlan, Optional.of(plan), BINDING, remote, remote),
          "literal " + i);
    }
  }

  @Test
  void theShapesOfBothPlansAreChecked() throws Exception {
    // A remote root that renames a field inside a struct column.
    Plan structs = Plan.parseFrom(remote(S));
    RelRoot root =
        structs.getRelations(0).getRoot().toBuilder().clearNames().addNames("s").addNames("g").build();
    byte[] renamed =
        structs.toBuilder().setRelations(0, PlanRel.newBuilder().setRoot(root)).build().toByteArray();
    assertTrue(rejected(renamed, null, columns(S)).contains("renames"));
    // A remote projection of a column outside its read.
    Plan projected = Plan.parseFrom(remote(I));
    RelRoot projectedRoot = projected.getRelations(0).getRoot();
    Rel project = projectedRoot.getInput();
    byte[] outside =
        projected.toBuilder()
            .setRelations(
                0,
                PlanRel.newBuilder()
                    .setRoot(
                        projectedRoot.toBuilder()
                            .setInput(
                                project.toBuilder()
                                    .setProject(
                                        project.getProject().toBuilder()
                                            .setExpressions(0, ref(99))))))
            .build()
            .toByteArray();
    violation(outside, null, columns(I));
    // A local projection selecting a negative position.
    violation(remote(I), new Local(columns(I)).filter(null, columns(I), -1), columns(I));
    // A remote result named as the remote output, of other types.
    List<BaseColumn> i = columns(I);
    NamedStruct text =
        LocalPlans.offeredSchema(List.of(BASE.get(T).named("i")));
    violation(remote(I), withLeaf(new Local(i).filter(null, i, 0), text), i);
    // A remote result whose logical types use the local plan's own anchor.
    List<BaseColumn> logical = columns(E, U);
    NamedStruct schema = LocalPlans.offeredSchema(logical);
    Type.Struct.Builder struct = schema.getStruct().toBuilder().clearTypes();
    for (Type type : schema.getStruct().getTypesList()) {
      struct.addTypes(
          type.toBuilder()
              .setUserDefined(type.getUserDefined().toBuilder().setTypeReference(Local.LOGICAL)));
    }
    NamedStruct anchored = schema.toBuilder().setStruct(struct).build();
    apply(remote(E, U), withLeaf(new Local(logical).filter(null, logical, 0, 1), anchored), logical);
  }

  /** A local plan over a remote result of another schema. */
  private static byte[] withLeaf(byte[] bytes, NamedStruct schema) throws Exception {
    Plan plan = Plan.parseFrom(bytes);
    RelRoot root = plan.getRelations(0).getRoot();
    Rel project = root.getInput();
    return plan.toBuilder()
        .setRelations(
            0,
            PlanRel.newBuilder()
                .setRoot(
                    root.toBuilder()
                        .setInput(
                            project.toBuilder()
                                .setProject(
                                    project.getProject().toBuilder()
                                        .setInput(Local.leaf(schema))))))
        .build()
        .toByteArray();
  }

  /** UnsignedBigInt's carrier, {@code decimal<20, 0>}, holds values outside the type. */
  @Test
  void unsignedBigIntLiteralsOutsideTheTypeRejectTheResult() throws Exception {
    List<BaseColumn> remote =
        BaseColumn.of(
            MetadataValues.table(BINDING, column("u64", 1, AnalyticsType.UNSIGNED_BIG_INT))
                .tableMetadata());
    byte[] remotePlan = OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray();
    Local local = new Local(remote);
    Expression u64 =
        literal(AnalyticsType.UNSIGNED_BIG_INT, Decimal.apply(new BigDecimal("7"), 20, 0));
    for (String outside : new String[] {"-1", "18446744073709551616", "99999999999999999999"}) {
      Expression literal =
          withCarrier(
              u64,
              Expression.Literal.newBuilder()
                  .setDecimal(decimalLiteral(new BigInteger(outside), 20, 0)));
      byte[] plan = local.filter(call(Function.EQUAL, ref(0), literal), remote, 0);
      assertThrows(
          LocalPlans.Rejected.class,
          () -> LocalPlans.apply(remotePlan, Optional.of(plan), BINDING, remote, remote),
          outside);
    }
    // The largest value is one.
    Expression largest =
        withCarrier(
            u64,
            Expression.Literal.newBuilder()
                .setDecimal(decimalLiteral(new BigInteger("18446744073709551615"), 20, 0)));
    LocalPlans.apply(
        remotePlan,
        Optional.of(local.filter(call(Function.EQUAL, ref(0), largest), remote, 0)),
        BINDING,
        remote,
        remote);
  }

  /** A decimal literal: the unscaled value as 16 bytes of little-endian two's complement. */
  private static Expression.Literal.Decimal decimalLiteral(
      BigInteger unscaled, int precision, int scale) {
    byte[] bigEndian = unscaled.toByteArray();
    byte[] bytes = new byte[16];
    for (int i = 0; i < 16; i++) {
      bytes[i] =
          i < bigEndian.length
              ? bigEndian[bigEndian.length - 1 - i]
              : (byte) (unscaled.signum() < 0 ? 0xff : 0);
    }
    return Expression.Literal.Decimal.newBuilder()
        .setValue(ByteString.copyFrom(bytes))
        .setPrecision(precision)
        .setScale(scale)
        .build();
  }

  /**
   * An emit on a relation other than a projection changes the columns it outputs, and so the
   * positions that the relations above it reference. The adapter follows emits only on projections,
   * so such a result is rejected rather than read by the wrong positions.
   */
  @Test
  void anEmitOutsideAProjectionRejectsTheResult() throws Exception {
    List<BaseColumn> remote =
        BaseColumn.of(
            MetadataValues.table(
                    BINDING, column("a", 1, AnalyticsType.INT), column("b", 2, AnalyticsType.INT))
                .tableMetadata());
    byte[] remotePlan = OfferedPlans.plan(BINDING, remote, null, List.of()).toByteArray();
    Local local = new Local(remote);
    List<BaseColumn> b = List.of(remote.get(1));
    // a > 5, emitting (b, a), then the project's input 0: b, which is 200 in the row kept.
    byte[] plan =
        local.plan(
            b, call(Function.GREATER, ref(0), literal(AnalyticsType.INT, 5)), List.of(), new int[] {0});
    byte[] filterEmits = withEmit(plan, Rel.RelTypeCase.FILTER, 1, 0);
    String reason =
        assertThrows(
                LocalPlans.Rejected.class,
                () -> LocalPlans.apply(remotePlan, Optional.of(filterEmits), BINDING, remote, b))
            .getMessage();
    assertTrue(reason.contains("emit"), reason);
    // The remote result emitting (b, a): the project's input 0 is b.
    byte[] leafEmits =
        withEmit(local.filter(null, b, 0), Rel.RelTypeCase.EXTENSION_LEAF, 1, 0);
    assertThrows(
        LocalPlans.Rejected.class,
        () -> LocalPlans.apply(remotePlan, Optional.of(leafEmits), BINDING, remote, b));
    // A remote read emitting (t, i), projected to its column 0: t, not i.
    rejected(withEmit(remote(I), Rel.RelTypeCase.READ, 1, 0), null, columns(I));
    // A remote filter emitting (t, i).
    byte[] filtered =
        OfferedPlans.plan(
                BINDING, BASE, new int[] {0}, List.of(OfferedPlans.call(Function.IS_NULL, ref(0))))
            .toByteArray();
    rejected(withEmit(filtered, Rel.RelTypeCase.FILTER, 1, 0), null, columns(I));
  }

  /** A plan whose first relation of a kind below the root and its projection has an emit. */
  private static byte[] withEmit(byte[] bytes, Rel.RelTypeCase kind, int... mapping)
      throws Exception {
    Plan plan = Plan.parseFrom(bytes);
    RelCommon.Emit.Builder emit = RelCommon.Emit.newBuilder();
    Arrays.stream(mapping).forEach(emit::addOutputMapping);
    RelCommon common = RelCommon.newBuilder().setEmit(emit).build();
    RelRoot root = plan.getRelations(0).getRoot();
    return plan.toBuilder()
        .setRelations(
            0,
            PlanRel.newBuilder()
                .setRoot(root.toBuilder().setInput(withEmit(root.getInput(), kind, common))))
        .build()
        .toByteArray();
  }

  private static Rel withEmit(Rel rel, Rel.RelTypeCase kind, RelCommon common) {
    switch (rel.getRelTypeCase()) {
      case PROJECT:
        return rel.toBuilder()
            .setProject(
                rel.getProject().toBuilder()
                    .setInput(withEmit(rel.getProject().getInput(), kind, common)))
            .build();
      case FILTER:
        return kind == Rel.RelTypeCase.FILTER
            ? rel.toBuilder().setFilter(rel.getFilter().toBuilder().setCommon(common)).build()
            : rel.toBuilder()
                .setFilter(
                    rel.getFilter().toBuilder()
                        .setInput(withEmit(rel.getFilter().getInput(), kind, common)))
                .build();
      case READ:
        return rel.toBuilder().setRead(rel.getRead().toBuilder().setCommon(common)).build();
      case EXTENSION_LEAF:
        return rel.toBuilder()
            .setExtensionLeaf(rel.getExtensionLeaf().toBuilder().setCommon(common))
            .build();
      default:
        throw new IllegalArgumentException(rel.getRelTypeCase().toString());
    }
  }

  /** The literal of an extension-encoded type with another carrier value. */
  private static Expression withCarrier(Expression literal, Expression.Literal.Builder carrier) {
    Expression.Literal.UserDefined defined = literal.getLiteral().getUserDefined();
    return Expression.newBuilder()
        .setLiteral(
            Expression.Literal.newBuilder()
                .setUserDefined(
                    defined.toBuilder()
                        .setStruct(Expression.Literal.Struct.newBuilder().addFields(carrier))))
        .build();
  }
}
