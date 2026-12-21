package com.scalar.db.analytics.connector.spark;

import com.google.protobuf.InvalidProtocolBufferException;
import com.scalar.db.analytics.connector.AnalyticsType;
import com.scalar.db.analytics.connector.spark.LocalProgram.Comparator;
import com.scalar.db.analytics.connector.spark.LocalProgram.Comparison;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURI;
import io.substrait.proto.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Applies a planned result ("Applying a planned result" in the adapter conventions): derives the
 * remote output from the remote plan, checks it against the requested columns, and lowers the local
 * plan, if any, into a {@link LocalProgram} over the remote output.
 *
 * <p>Two kinds of failure differ. A result the adapter cannot install, because its remote plan is
 * outside the shapes the adapter reads or its local plan has an expression the adapter does not
 * lower, is {@link Rejected}: the scan drops it and tries another request. A result that breaks the
 * contract, which only a defect of the library or the Connector produces, fails the query: its
 * local plan is the {@code Project? -> Filter? -> RemoteResult} shape over the remote output,
 * producing the requested columns ("Substrait subset" in the connector contract).
 */
final class LocalPlans {
  static final String REMOTE_RESULT_TYPE_URL =
      "urn:scalardb:analytics:substrait:remote-result-schema:v1";

  private static final Pattern UUID =
      Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

  private static final long MICROS_PER_DAY = 86_400_000_000L;

  private static final BigInteger UNSIGNED_BIG_INT_MAX =
      BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

  private LocalPlans() {}

  /** A planned result the adapter cannot install; the reason names no value of the query. */
  static final class Rejected extends Exception {
    private static final long serialVersionUID = 1L;

    Rejected(String reason) {
      super(reason, null, false, false);
    }
  }

  /** An installable result: the remote output's columns and the program producing the scan's. */
  static final class Applied {
    /** The remote output's columns, as the stream returns them. */
    final List<BaseColumn> remote;

    final LocalProgram program;

    /** The local plan's operators, outermost first, for the scan's description. */
    final List<String> localOperators;

    Applied(List<BaseColumn> remote, LocalProgram program, List<String> localOperators) {
      this.remote = remote;
      this.program = program;
      this.localOperators = localOperators;
    }
  }

  /**
   * Applies a planned result of an offered plan.
   *
   * @param remotePlan the result's remote plan
   * @param localPlan the result's local plan, absent for a complete pushdown
   * @param binding the offered table binding
   * @param base the offered base schema
   * @param requested the offered plan's output columns: the scan's read schema
   * @throws Rejected if the adapter cannot install the result
   * @throws IllegalStateException if the result breaks the contract
   */
  static Applied apply(
      byte[] remotePlan,
      Optional<byte[]> localPlan,
      List<String> binding,
      List<BaseColumn> base,
      List<BaseColumn> requested)
      throws Rejected {
    List<BaseColumn> remote = remoteOutput(parse(remotePlan, "remote"), binding, base);
    if (localPlan.isEmpty()) {
      if (!names(remote).equals(names(requested))) {
        throw violation("the remote output without a local plan is not the requested columns");
      }
      List<DataType> types = new ArrayList<>();
      for (int i = 0; i < remote.size(); i++) {
        if (!remote.get(i).type.equals(requested.get(i).type)
            || remote.get(i).nullable != requested.get(i).nullable) {
          throw violation(
              "the remote output column " + (i + 1) + " has another type than requested");
        }
        types.add(requested.get(i).sparkType.orElseThrow());
      }
      return new Applied(remote, LocalProgram.identity(types), List.of());
    }
    return lower(parse(localPlan.get(), "local"), remote, requested);
  }

  private static Plan parse(byte[] bytes, String which) {
    try {
      return Plan.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw violation("its " + which + " plan is not a Substrait plan");
    }
  }

  static IllegalStateException violation(String what) {
    return new IllegalStateException(
        "ScalarDB Analytics returned a planned result that breaks the contract: " + what);
  }

  /**
   * The output columns of a remote plan: {@code ProjectRel? -> FilterRel? -> ReadRel} over the
   * offered binding and base schema, projecting columns of the read by direct references. Only the
   * projection may have an emit.
   */
  static List<BaseColumn> remoteOutput(Plan plan, List<String> binding, List<BaseColumn> base)
      throws Rejected {
    if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
      throw new Rejected("the remote plan has no single root");
    }
    RelRoot root = plan.getRelations(0).getRoot();
    Rel relation = root.getInput();
    ProjectRel project = null;
    if (relation.hasProject()) {
      project = relation.getProject();
      relation = project.getInput();
    }
    if (relation.hasFilter()) {
      if (relation.getFilter().getCommon().hasEmit()) {
        throw new Rejected("the remote plan's filter has an emit");
      }
      relation = relation.getFilter().getInput();
    }
    if (!relation.hasRead()) {
      throw new Rejected("the remote plan is outside the shapes the adapter reads");
    }
    ReadRel read = relation.getRead();
    if (read.getCommon().hasEmit()) {
      throw new Rejected("the remote plan's read has an emit");
    }
    if (!read.hasNamedTable()
        || !read.getNamedTable().getNamesList().equals(binding)
        || read.hasFilter()
        || read.hasBestEffortFilter()
        || read.hasProjection()) {
      throw new Rejected("the remote plan's read is not the offered read");
    }
    Extensions extensions = new Extensions(plan);
    NamedStruct offered = offeredSchema(base);
    if (!read.getBaseSchema().getNamesList().equals(offered.getNamesList())
        || !extensions
            .normalize(Type.newBuilder().setStruct(read.getBaseSchema().getStruct()).build())
            .equals(Type.newBuilder().setStruct(offered.getStruct()).build())) {
      throw new Rejected("the remote plan's read is not the offered read");
    }
    List<BaseColumn> columns = new ArrayList<>(base);
    if (project != null) {
      List<BaseColumn> inputs = new ArrayList<>(columns);
      for (Expression expression : project.getExpressionsList()) {
        int position = directField(expression);
        if (position < 0) {
          throw new Rejected("the remote projection computes a column");
        }
        if (position >= columns.size()) {
          throw violation("the remote projection references a column outside its read");
        }
        inputs.add(columns.get(position));
      }
      columns = emit(project, inputs, "remote");
    }
    // The root names name the output columns; the names inside a column are its type's.
    List<String> names = root.getNamesList();
    if (names.size() != names(columns).size()) {
      throw violation("the remote plan's root names do not match its output");
    }
    List<BaseColumn> output = new ArrayList<>();
    int next = 0;
    for (BaseColumn column : columns) {
      BaseColumn renamed = column.named(names.get(next));
      if (!names(List.of(renamed)).equals(names.subList(next, next + names(List.of(column)).size()))) {
        throw new Rejected("the remote plan renames fields inside a column");
      }
      next += names(List.of(column)).size();
      output.add(renamed);
    }
    return output;
  }

  /** A project's output: its input and expression columns as its emit selects them. */
  private static <T> List<T> emit(ProjectRel project, List<T> inputs, String which) {
    if (!project.hasCommon() || !project.getCommon().hasEmit()) {
      return inputs;
    }
    List<T> output = new ArrayList<>();
    for (int position : project.getCommon().getEmit().getOutputMappingList()) {
      if (position < 0 || position >= inputs.size()) {
        throw violation("the " + which + " projection selects a column outside its input");
      }
      output.add(inputs.get(position));
    }
    return output;
  }

  /** Columns as a Substrait schema, as {@link OfferedPlans} encodes a base schema. */
  static NamedStruct offeredSchema(List<BaseColumn> base) {
    NamedStruct.Builder schema = NamedStruct.newBuilder();
    Type.Struct.Builder types =
        Type.Struct.newBuilder().setNullability(OfferedPlans.required(true));
    for (BaseColumn column : base) {
      schema.addNames(column.name);
      types.addTypes(OfferedPlans.SubstraitTypes.of(column.type, column.nullable, schema::addNames));
    }
    return schema.setStruct(types).build();
  }

  /** The names of columns as a Substrait root lists them: each name, then those inside it. */
  static List<String> names(List<BaseColumn> columns) {
    List<String> names = new ArrayList<>();
    for (BaseColumn column : columns) {
      names.add(column.name);
      OfferedPlans.SubstraitTypes.of(column.type, column.nullable, names::add);
    }
    return names;
  }

  /** The position a direct reference to a top-level column selects, or -1. */
  static int directField(Expression expression) {
    if (!expression.hasSelection()) {
      return -1;
    }
    Expression.FieldReference reference = expression.getSelection();
    if (!reference.hasRootReference()
        || !reference.hasDirectReference()
        || !reference.getDirectReference().hasStructField()
        || reference.getDirectReference().getStructField().hasChild()) {
      return -1;
    }
    return reference.getDirectReference().getStructField().getField();
  }

  /** Lowers a local plan over the remote output into a program producing the requested columns. */
  static Applied lower(Plan plan, List<BaseColumn> remote, List<BaseColumn> requested)
      throws Rejected {
    if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
      throw violation("the local plan has no single root");
    }
    RelRoot root = plan.getRelations(0).getRoot();
    Rel relation = root.getInput();
    ProjectRel project = null;
    FilterRel filter = null;
    List<String> operators = new ArrayList<>();
    if (relation.hasProject()) {
      project = relation.getProject();
      relation = project.getInput();
      operators.add("Project");
    }
    if (relation.hasFilter()) {
      filter = relation.getFilter();
      relation = filter.getInput();
      operators.add("Filter");
    }
    if (!relation.hasExtensionLeaf()
        || !relation.getExtensionLeaf().getDetail().getTypeUrl().equals(REMOTE_RESULT_TYPE_URL)) {
      throw violation("the local plan's operators are not over the remote result");
    }
    Extensions extensions = new Extensions(plan);
    NamedStruct leaf;
    try {
      leaf = NamedStruct.parseFrom(relation.getExtensionLeaf().getDetail().getValue());
    } catch (InvalidProtocolBufferException e) {
      throw violation("the remote result schema cannot be parsed");
    }
    NamedStruct expected = offeredSchema(remote);
    if (!leaf.getNamesList().equals(expected.getNamesList())
        || !extensions
            .normalize(Type.newBuilder().setStruct(leaf.getStruct()).build())
            .equals(Type.newBuilder().setStruct(expected.getStruct()).build())) {
      throw violation("the remote result differs from the remote plan's output");
    }
    if (!root.getNamesList().equals(names(requested))) {
      throw violation("the local plan's output names are not the requested columns");
    }
    // An emit changes the columns a relation outputs, and so the positions the relations above it
    // reference; the adapter follows emits on projections only.
    if ((filter != null && filter.getCommon().hasEmit())
        || relation.getExtensionLeaf().getCommon().hasEmit()) {
      throw new Rejected("the local plan has an emit outside its projection");
    }
    Lowering lowering = new Lowering(extensions, remote);
    LocalProgram.Expression condition = null;
    if (filter != null) {
      Typed lowered = lowering.lower(filter.getCondition(), AnalyticsType.BOOLEAN);
      if (lowered.type.kind() != AnalyticsType.Kind.BOOLEAN) {
        throw violation("the local filter is not Boolean");
      }
      condition = lowered.expression;
    }
    List<Expression> expressions =
        project == null ? List.of() : project.getExpressionsList();
    // Each output's position among the project's inputs: the remote columns, then its expressions.
    List<Integer> positions = new ArrayList<>();
    for (int i = 0; i < remote.size() + expressions.size(); i++) {
      positions.add(i);
    }
    if (project != null) {
      positions = emit(project, positions, "local");
    }
    if (positions.size() != requested.size()) {
      throw violation("the local plan's output is not the requested columns");
    }
    List<LocalProgram.Expression> outputs = new ArrayList<>();
    for (int i = 0; i < positions.size(); i++) {
      int position = positions.get(i);
      BaseColumn column = requested.get(i);
      Typed output =
          position < remote.size()
              ? lowering.column(position)
              : lowering.lower(expressions.get(position - remote.size()), column.type);
      if (!output.type.equals(column.type)) {
        throw violation("the local plan's output column " + (i + 1) + " has another type");
      }
      if (output.expression.nullable && !column.nullable) {
        throw new Rejected("the local plan may give null for a column that has none");
      }
      outputs.add(output.expression);
    }
    return new Applied(remote, new LocalProgram(condition, outputs), operators);
  }

  /** A lowered expression with its Analytics type. */
  private static final class Typed {
    final LocalProgram.Expression expression;
    final AnalyticsType type;

    Typed(LocalProgram.Expression expression, AnalyticsType type) {
      this.expression = expression;
      this.type = type;
    }
  }

  /** A plan's extension declarations, by anchor. */
  private static final class Extensions {
    final Map<Integer, String> functions = new HashMap<>();
    final Map<Integer, Boolean> logical = new HashMap<>();

    Extensions(Plan plan) {
      Map<Integer, String> uris = new HashMap<>();
      for (SimpleExtensionURI uri : plan.getExtensionUrisList()) {
        uris.put(uri.getExtensionUriAnchor(), uri.getUri());
      }
      for (SimpleExtensionDeclaration declaration : plan.getExtensionsList()) {
        if (declaration.hasExtensionFunction()) {
          SimpleExtensionDeclaration.ExtensionFunction function =
              declaration.getExtensionFunction();
          functions.put(
              function.getFunctionAnchor(),
              uris.get(function.getExtensionUriReference()) + "#" + function.getName());
        } else if (declaration.hasExtensionType()) {
          SimpleExtensionDeclaration.ExtensionType type = declaration.getExtensionType();
          logical.put(
              type.getTypeAnchor(),
              OfferedPlans.LOGICAL_TYPE_URN.equals(uris.get(type.getExtensionUriReference()))
                  && type.getName().equals("logical"));
        }
      }
    }

    /** The function an anchor declares, as its URI, {@code #}, and its name. */
    String function(int anchor) throws Rejected {
      String function = functions.get(anchor);
      if (function == null) {
        throw new Rejected("the local plan calls an undeclared function");
      }
      return function;
    }

    /**
     * The type with its {@code logical} types referenced as the adapter's offered plans do, so that
     * types from plans with other anchors compare equal; another user-defined type is left as is.
     */
    Type normalize(Type type) {
      switch (type.getKindCase()) {
        case USER_DEFINED:
          {
            Type.UserDefined defined = type.getUserDefined();
            if (!logical.getOrDefault(defined.getTypeReference(), false)) {
              return type;
            }
            return type.toBuilder()
                .setUserDefined(defined.toBuilder().setTypeReference(OfferedPlans.LOGICAL_TYPE))
                .build();
          }
        case LIST:
          return type.toBuilder()
              .setList(type.getList().toBuilder().setType(normalize(type.getList().getType())))
              .build();
        case MAP:
          return type.toBuilder()
              .setMap(
                  type.getMap().toBuilder()
                      .setKey(normalize(type.getMap().getKey()))
                      .setValue(normalize(type.getMap().getValue())))
              .build();
        case STRUCT:
          {
            Type.Struct.Builder struct = type.getStruct().toBuilder().clearTypes();
            for (Type field : type.getStruct().getTypesList()) {
              struct.addTypes(normalize(field));
            }
            return type.toBuilder().setStruct(struct).build();
          }
        default:
          return type;
      }
    }
  }

  /** Lowers the expressions of one local plan over the remote output's columns. */
  private static final class Lowering {
    private final Extensions extensions;
    private final List<BaseColumn> remote;

    Lowering(Extensions extensions, List<BaseColumn> remote) {
      this.extensions = extensions;
      this.remote = remote;
    }

    /** A column of the remote output; it needs a Spark type to be read. */
    Typed column(int position) throws Rejected {
      if (position < 0 || position >= remote.size()) {
        throw violation("the local plan references a column outside the remote output");
      }
      BaseColumn column = remote.get(position);
      if (column.sparkType.isEmpty()) {
        throw new Rejected("the local plan reads a column that Spark has no type for");
      }
      return new Typed(
          new LocalProgram.Field(position, column.sparkType.get(), column.nullable), column.type);
    }

    /**
     * Lowers an expression; a literal takes {@code expected} as its type, or is rejected when
     * {@code expected} is null.
     */
    Typed lower(Expression expression, AnalyticsType expected) throws Rejected {
      switch (expression.getRexTypeCase()) {
        case SELECTION:
          {
            int position = directField(expression);
            if (position < 0) {
              throw new Rejected("the local plan references a field inside a column");
            }
            return column(position);
          }
        case LITERAL:
          if (expected == null) {
            throw new Rejected("the local plan has a literal without a typed operand");
          }
          return new Typed(literal(expression.getLiteral(), expected), expected);
        case SCALAR_FUNCTION:
          return call(expression.getScalarFunction());
        default:
          throw new Rejected(
              "the local plan has a " + expression.getRexTypeCase() + " expression");
      }
    }

    // The deprecated `args` must be empty: an argument there is outside the profile.
    @SuppressWarnings("deprecation")
    private Typed call(Expression.ScalarFunction call) throws Rejected {
      String function = extensions.function(call.getFunctionReference());
      if (call.getArgsCount() > 0 || call.getOptionsCount() > 0) {
        throw new Rejected("the local plan calls a function with options");
      }
      List<Expression> arguments = new ArrayList<>();
      for (FunctionArgument argument : call.getArgumentsList()) {
        if (!argument.hasValue()) {
          throw new Rejected("the local plan has a function argument that is not a value");
        }
        arguments.add(argument.getValue());
      }
      int hash = function.lastIndexOf('#');
      String uri = function.substring(0, hash);
      String name = function.substring(hash + 1);
      if (uri.equals(OfferedPlans.COMPARISON_FUNCTIONS_URI)) {
        Comparison comparison = comparison(name);
        if (comparison != null) {
          arity(arguments, 2);
          return compare(comparison, arguments.get(0), arguments.get(1));
        }
        if (name.equals("is_null:any") || name.equals("is_not_null:any")) {
          arity(arguments, 1);
          Typed operand = lower(arguments.get(0), null);
          return bool(new LocalProgram.NullCheck(name.equals("is_null:any"), operand.expression));
        }
      } else if (uri.equals(OfferedPlans.BOOLEAN_FUNCTIONS_URI)) {
        if (name.equals("and:bool_bool") || name.equals("or:bool_bool")) {
          arity(arguments, 2);
          return bool(
              new LocalProgram.Logic(
                  name.equals("and:bool_bool"),
                  bool(arguments.get(0)).expression,
                  bool(arguments.get(1)).expression));
        }
        if (name.equals("not:bool")) {
          arity(arguments, 1);
          return bool(new LocalProgram.Not(bool(arguments.get(0)).expression));
        }
      }
      throw new Rejected("the local plan calls a function the adapter does not run");
    }

    private static Comparison comparison(String name) {
      switch (name) {
        case "equal:any1_any1":
          return Comparison.EQUAL;
        case "not_equal:any1_any1":
          return Comparison.NOT_EQUAL;
        case "lt:any1_any1":
          return Comparison.LESS;
        case "lte:any1_any1":
          return Comparison.LESS_OR_EQUAL;
        case "gt:any1_any1":
          return Comparison.GREATER;
        case "gte:any1_any1":
          return Comparison.GREATER_OR_EQUAL;
        default:
          return null;
      }
    }

    private static void arity(List<Expression> arguments, int count) throws Rejected {
      if (arguments.size() != count) {
        throw new Rejected("the local plan calls a function with another number of arguments");
      }
    }

    private static Typed bool(LocalProgram.Expression expression) {
      return new Typed(expression, AnalyticsType.BOOLEAN);
    }

    /** A Boolean operand. */
    private Typed bool(Expression expression) throws Rejected {
      Typed operand = lower(expression, AnalyticsType.BOOLEAN);
      if (operand.type.kind() != AnalyticsType.Kind.BOOLEAN) {
        throw new Rejected("the local plan applies a Boolean function to another type");
      }
      return operand;
    }

    /**
     * A comparison of two operands of one Analytics type, which defines the comparison: a literal
     * takes the other operand's type.
     */
    private Typed compare(Comparison comparison, Expression left, Expression right)
        throws Rejected {
      Typed a;
      Typed b;
      if (left.hasLiteral()) {
        b = lower(right, null);
        a = lower(left, b.type);
      } else {
        a = lower(left, null);
        b = lower(right, a.type);
      }
      if (!a.type.equals(b.type)) {
        throw new Rejected("the local plan compares values of different types");
      }
      Predicates.Comparisons offered = Predicates.comparisons(a.type);
      boolean equality = comparison == Comparison.EQUAL || comparison == Comparison.NOT_EQUAL;
      if (offered == Predicates.Comparisons.NONE
          || (!equality && offered != Predicates.Comparisons.ORDER)) {
        throw new Rejected("the local plan has a comparison the adapter does not run for its type");
      }
      return bool(
          new LocalProgram.Compare(comparison, comparator(a.type), a.expression, b.expression));
    }

    /** How the Spark values of a type with a comparison compare. */
    private static Comparator comparator(AnalyticsType type) {
      switch (type.kind()) {
        case BOOLEAN:
          return new Comparator(Comparator.Kind.BOOLEAN);
        case BYTE:
          return new Comparator(Comparator.Kind.BYTE);
        case SMALL_INT:
        case UNSIGNED_BYTE:
        case YEAR:
          return new Comparator(Comparator.Kind.SHORT);
        case INT:
        case UNSIGNED_SMALL_INT:
        case DATE:
          return new Comparator(Comparator.Kind.INT);
        case BIG_INT:
        case UNSIGNED_INT:
        case TIMESTAMP:
        case TIMESTAMP_TZ:
        case DURATION:
          return new Comparator(Comparator.Kind.LONG);
        case FLOAT:
          return new Comparator(Comparator.Kind.FLOAT);
        case DOUBLE:
          return new Comparator(Comparator.Kind.DOUBLE);
        case DECIMAL:
        case UNSIGNED_BIG_INT:
          {
            DecimalType decimal = (DecimalType) SparkTypes.of(type).orElseThrow();
            return new Comparator(
                Comparator.Kind.DECIMAL, decimal.precision(), decimal.scale());
          }
        // Time is fixed-width text, whose byte order is the times' order.
        case TEXT:
        case TIME:
        case UUID:
        case ENUM:
        case JSON:
          return new Comparator(Comparator.Kind.TEXT);
        case BLOB:
          return new Comparator(Comparator.Kind.BINARY);
        default:
          throw new IllegalArgumentException("no comparison for " + type.kind());
      }
    }

    /** A literal of a type, as the value of the type's Spark type. */
    private LocalProgram.Literal literal(Expression.Literal literal, AnalyticsType type)
        throws Rejected {
      Optional<DataType> sparkType = SparkTypes.of(type);
      if (sparkType.isEmpty()) {
        throw new Rejected("the local plan has a literal of a type Spark has none for");
      }
      if (literal.getTypeVariationReference() != 0) {
        throw new Rejected("the local plan has a literal of a type variation");
      }
      if (literal.hasNull()) {
        Type declared = extensions.normalize(literal.getNull());
        Type expected = OfferedPlans.SubstraitTypes.of(type, true, name -> {});
        if (!nullable(declared).equals(expected)) {
          throw new Rejected("the local plan has a null of another type");
        }
        return new LocalProgram.Literal(sparkType.get(), null);
      }
      return new LocalProgram.Literal(sparkType.get(), value(literal, type));
    }

    /** A type as a nullable type. */
    private static Type nullable(Type type) {
      Type.Builder builder = type.toBuilder();
      Type.Nullability nullable = Type.Nullability.NULLABILITY_NULLABLE;
      switch (type.getKindCase()) {
        case BOOL:
          return builder.setBool(type.getBool().toBuilder().setNullability(nullable)).build();
        case I8:
          return builder.setI8(type.getI8().toBuilder().setNullability(nullable)).build();
        case I16:
          return builder.setI16(type.getI16().toBuilder().setNullability(nullable)).build();
        case I32:
          return builder.setI32(type.getI32().toBuilder().setNullability(nullable)).build();
        case I64:
          return builder.setI64(type.getI64().toBuilder().setNullability(nullable)).build();
        case FP32:
          return builder.setFp32(type.getFp32().toBuilder().setNullability(nullable)).build();
        case FP64:
          return builder.setFp64(type.getFp64().toBuilder().setNullability(nullable)).build();
        case STRING:
          return builder.setString(type.getString().toBuilder().setNullability(nullable)).build();
        case BINARY:
          return builder.setBinary(type.getBinary().toBuilder().setNullability(nullable)).build();
        case DATE:
          return builder.setDate(type.getDate().toBuilder().setNullability(nullable)).build();
        case DECIMAL:
          return builder
              .setDecimal(type.getDecimal().toBuilder().setNullability(nullable))
              .build();
        case PRECISION_TIME:
          return builder
              .setPrecisionTime(type.getPrecisionTime().toBuilder().setNullability(nullable))
              .build();
        case PRECISION_TIMESTAMP:
          return builder
              .setPrecisionTimestamp(
                  type.getPrecisionTimestamp().toBuilder().setNullability(nullable))
              .build();
        case PRECISION_TIMESTAMP_TZ:
          return builder
              .setPrecisionTimestampTz(
                  type.getPrecisionTimestampTz().toBuilder().setNullability(nullable))
              .build();
        case INTERVAL_DAY:
          return builder
              .setIntervalDay(type.getIntervalDay().toBuilder().setNullability(nullable))
              .build();
        case USER_DEFINED:
          return builder
              .setUserDefined(type.getUserDefined().toBuilder().setNullability(nullable))
              .build();
        default:
          // Not a type of a literal the adapter lowers: it compares unequal.
          return type;
      }
    }

    /**
     * The value of a non-null literal of a type, or a rejection when the literal is not of that
     * type or not a value of it.
     */
    private Object value(Expression.Literal literal, AnalyticsType type) throws Rejected {
      switch (type.kind()) {
        case BOOLEAN:
          expect(literal, Expression.Literal.LiteralTypeCase.BOOLEAN);
          return literal.getBoolean();
        case BYTE:
          expect(literal, Expression.Literal.LiteralTypeCase.I8);
          return (byte) range(literal.getI8(), Byte.MIN_VALUE, Byte.MAX_VALUE);
        case SMALL_INT:
          expect(literal, Expression.Literal.LiteralTypeCase.I16);
          return (short) range(literal.getI16(), Short.MIN_VALUE, Short.MAX_VALUE);
        case INT:
          expect(literal, Expression.Literal.LiteralTypeCase.I32);
          return literal.getI32();
        case BIG_INT:
          expect(literal, Expression.Literal.LiteralTypeCase.I64);
          return literal.getI64();
        case FLOAT:
          expect(literal, Expression.Literal.LiteralTypeCase.FP32);
          return literal.getFp32();
        case DOUBLE:
          expect(literal, Expression.Literal.LiteralTypeCase.FP64);
          return literal.getFp64();
        case DECIMAL:
          {
            AnalyticsType.DecimalType decimal = (AnalyticsType.DecimalType) type;
            return decimal(literal, decimal.precision(), decimal.scale());
          }
        case TEXT:
          expect(literal, Expression.Literal.LiteralTypeCase.STRING);
          return UTF8String.fromString(literal.getString());
        case BLOB:
          expect(literal, Expression.Literal.LiteralTypeCase.BINARY);
          return literal.getBinary().toByteArray();
        case DATE:
          expect(literal, Expression.Literal.LiteralTypeCase.DATE);
          return literal.getDate();
        case TIME:
          {
            expect(literal, Expression.Literal.LiteralTypeCase.PRECISION_TIME);
            Expression.Literal.PrecisionTime time = literal.getPrecisionTime();
            if (time.getPrecision() != 6) {
              throw new Rejected("the local plan has a time literal of another precision");
            }
            return UTF8String.fromString(
                ArrowColumns.format(range(time.getValue(), 0, MICROS_PER_DAY - 1)));
          }
        case TIMESTAMP:
          {
            expect(literal, Expression.Literal.LiteralTypeCase.PRECISION_TIMESTAMP);
            if (literal.getPrecisionTimestamp().getPrecision() != 6) {
              throw new Rejected("the local plan has a timestamp literal of another precision");
            }
            return literal.getPrecisionTimestamp().getValue();
          }
        case TIMESTAMP_TZ:
          {
            expect(literal, Expression.Literal.LiteralTypeCase.PRECISION_TIMESTAMP_TZ);
            if (literal.getPrecisionTimestampTz().getPrecision() != 6) {
              throw new Rejected("the local plan has a timestamp literal of another precision");
            }
            return literal.getPrecisionTimestampTz().getValue();
          }
        case DURATION:
          return duration(literal);
        case UNSIGNED_BYTE:
          return (short) range(carrier(literal, type, Kind.I16).getI16(), 0, 0xff);
        case UNSIGNED_SMALL_INT:
          return (int) range(carrier(literal, type, Kind.I32).getI32(), 0, 0xffff);
        case UNSIGNED_INT:
          return range(carrier(literal, type, Kind.I64).getI64(), 0, 0xffffffffL);
        case UNSIGNED_BIG_INT:
          {
            // decimal<20, 0> also holds negative numbers and numbers above 2^64 - 1.
            Decimal value = decimal(carrier(literal, type, Kind.DECIMAL), 20, 0);
            BigInteger number = value.toJavaBigDecimal().toBigIntegerExact();
            if (number.signum() < 0 || number.compareTo(UNSIGNED_BIG_INT_MAX) > 0) {
              throw new Rejected("the local plan has a literal outside its type's values");
            }
            return value;
          }
        case UUID:
          {
            String text = carrier(literal, type, Kind.STRING).getString();
            // Its equality is its canonical text's, which the stream's values are in.
            if (!UUID.matcher(text).matches()) {
              throw new Rejected("the local plan has a UUID literal that is not canonical");
            }
            return UTF8String.fromString(text);
          }
        case ENUM:
          {
            String text = carrier(literal, type, Kind.STRING).getString();
            if (!((AnalyticsType.EnumType) type).members().contains(text)) {
              throw new Rejected("the local plan has an enum literal that is not a member");
            }
            return UTF8String.fromString(text);
          }
        case JSON:
          return UTF8String.fromString(carrier(literal, type, Kind.STRING).getString());
        case YEAR:
          return (short) range(carrier(literal, type, Kind.I16).getI16(), Short.MIN_VALUE,
              Short.MAX_VALUE);
        default:
          throw new Rejected("the local plan has a literal of a type the adapter does not run");
      }
    }

    private enum Kind {
      I16,
      I32,
      I64,
      DECIMAL,
      STRING
    }

    /** The carrier value of a literal of an extension-encoded type, in its struct form. */
    private Expression.Literal carrier(Expression.Literal literal, AnalyticsType type, Kind kind)
        throws Rejected {
      expect(literal, Expression.Literal.LiteralTypeCase.USER_DEFINED);
      Expression.Literal.UserDefined defined = literal.getUserDefined();
      Type.UserDefined declared =
          OfferedPlans.SubstraitTypes.of(type, false, name -> {}).getUserDefined();
      if (!extensions.logical.getOrDefault(defined.getTypeReference(), false)
          || !defined.getTypeParametersList().equals(declared.getTypeParametersList())
          || !defined.hasStruct()
          || defined.getStruct().getFieldsCount() != 1) {
        throw new Rejected("the local plan has a literal of another type");
      }
      Expression.Literal value = defined.getStruct().getFields(0);
      Expression.Literal.LiteralTypeCase expected;
      switch (kind) {
        case I16:
          expected = Expression.Literal.LiteralTypeCase.I16;
          break;
        case I32:
          expected = Expression.Literal.LiteralTypeCase.I32;
          break;
        case I64:
          expected = Expression.Literal.LiteralTypeCase.I64;
          break;
        case DECIMAL:
          expected = Expression.Literal.LiteralTypeCase.DECIMAL;
          break;
        default:
          expected = Expression.Literal.LiteralTypeCase.STRING;
          break;
      }
      expect(value, expected);
      return value;
    }

    private static void expect(Expression.Literal literal, Expression.Literal.LiteralTypeCase kind)
        throws Rejected {
      if (literal.getLiteralTypeCase() != kind) {
        throw new Rejected("the local plan has a literal of another type");
      }
    }

    private static long range(long value, long min, long max) throws Rejected {
      if (value < min || value > max) {
        throw new Rejected("the local plan has a literal outside its type's values");
      }
      return value;
    }

    /**
     * A decimal literal of exactly a precision and scale: its unscaled value is 16 bytes of
     * little-endian two's complement.
     */
    private static Decimal decimal(Expression.Literal literal, int precision, int scale)
        throws Rejected {
      expect(literal, Expression.Literal.LiteralTypeCase.DECIMAL);
      Expression.Literal.Decimal decimal = literal.getDecimal();
      byte[] bytes = decimal.getValue().toByteArray();
      if (decimal.getPrecision() != precision
          || decimal.getScale() != scale
          || bytes.length != 16
          || scale < 0) {
        throw new Rejected("the local plan has a decimal literal of another type");
      }
      byte[] bigEndian = new byte[16];
      for (int i = 0; i < 16; i++) {
        bigEndian[i] = bytes[15 - i];
      }
      BigInteger unscaled = new BigInteger(bigEndian);
      if (unscaled.abs().compareTo(BigInteger.TEN.pow(precision)) >= 0) {
        throw new Rejected("the local plan has a literal outside its type's values");
      }
      return Decimal.apply(new BigDecimal(unscaled, scale), precision, scale);
    }

    /**
     * A Duration literal in microseconds. Substrait's {@code interval_day<6>} literal has days,
     * seconds, and subseconds of its precision, or microseconds in the deprecated form, which the
     * library writes.
     */
    @SuppressWarnings("deprecation") // The library writes the deprecated microseconds.
    private static long duration(Expression.Literal literal) throws Rejected {
      expect(literal, Expression.Literal.LiteralTypeCase.INTERVAL_DAY_TO_SECOND);
      Expression.Literal.IntervalDayToSecond interval = literal.getIntervalDayToSecond();
      long subseconds;
      switch (interval.getPrecisionModeCase()) {
        case PRECISION:
          if (interval.getPrecision() != 6) {
            throw new Rejected("the local plan has a duration literal of another precision");
          }
          subseconds = interval.getSubseconds();
          break;
        case MICROSECONDS:
          subseconds = interval.getMicroseconds();
          break;
        default:
          // Whole seconds.
          if (interval.getSubseconds() != 0) {
            throw new Rejected("the local plan has a duration literal without a precision");
          }
          subseconds = 0;
          break;
      }
      try {
        return Math.addExact(
            Math.addExact(
                Math.multiplyExact((long) interval.getDays(), MICROS_PER_DAY),
                Math.multiplyExact((long) interval.getSeconds(), 1_000_000L)),
            subseconds);
      } catch (ArithmeticException e) {
        throw new Rejected("the local plan has a literal outside its type's values");
      }
    }
  }
}
