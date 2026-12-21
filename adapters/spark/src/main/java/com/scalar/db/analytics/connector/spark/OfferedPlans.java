package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.AnalyticsType;
import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURI;
import io.substrait.proto.Type;
import java.util.List;

/**
 * Offered plans: one scan of one table as a complete Substrait request, in the contract's {@code
 * RelRoot -> ProjectRel? -> FilterRel? -> ReadRel} shape ("Read request representation" in the
 * connector contract), as the DuckDB adapter builds them.
 */
final class OfferedPlans {
  static final String COMPARISON_FUNCTIONS_URI =
      "https://github.com/substrait-io/substrait/blob/v0.69.0/extensions/functions_comparison.yaml";
  static final String BOOLEAN_FUNCTIONS_URI =
      "https://github.com/substrait-io/substrait/blob/v0.69.0/extensions/functions_boolean.yaml";
  static final String LOGICAL_TYPE_URN = "urn:scalardb:analytics:substrait:logical";

  /** The anchor of the declared {@code logical} type. */
  static final int LOGICAL_TYPE = 1;

  /** The functions every offered plan declares, by anchor: the ordinal plus one. */
  enum Function {
    EQUAL(1, "equal:any1_any1"),
    NOT_EQUAL(1, "not_equal:any1_any1"),
    LESS(1, "lt:any1_any1"),
    LESS_OR_EQUAL(1, "lte:any1_any1"),
    GREATER(1, "gt:any1_any1"),
    GREATER_OR_EQUAL(1, "gte:any1_any1"),
    IS_NULL(1, "is_null:any"),
    IS_NOT_NULL(1, "is_not_null:any"),
    AND(2, "and:bool_bool"),
    OR(2, "or:bool_bool"),
    NOT(2, "not:bool");

    final int uriAnchor;
    final String signature;

    Function(int uriAnchor, String signature) {
      this.uriAnchor = uriAnchor;
      this.signature = signature;
    }

    int anchor() {
      return ordinal() + 1;
    }
  }

  private OfferedPlans() {}

  /**
   * Builds the offered plan that reads the rows of the table satisfying every condition.
   *
   * @param binding the table's name path, copied from its table metadata
   * @param base the table's base schema
   * @param columns the positions of the base schema to output, through a {@code ProjectRel}; null
   *     for none, so that the plan outputs the base schema
   * @param conditions conditions over the base schema, AND-ed in a {@code FilterRel}
   */
  static Plan plan(
      List<String> binding, List<BaseColumn> base, int[] columns, List<Expression> conditions) {
    Plan.Builder plan = Plan.newBuilder();
    String[] uris = {COMPARISON_FUNCTIONS_URI, BOOLEAN_FUNCTIONS_URI, LOGICAL_TYPE_URN};
    for (int i = 0; i < uris.length; i++) {
      plan.addExtensionUris(
          SimpleExtensionURI.newBuilder().setExtensionUriAnchor(i + 1).setUri(uris[i]));
    }
    for (Function function : Function.values()) {
      plan.addExtensions(
          SimpleExtensionDeclaration.newBuilder()
              .setExtensionFunction(
                  SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                      .setExtensionUriReference(function.uriAnchor)
                      .setFunctionAnchor(function.anchor())
                      .setName(function.signature)));
    }
    plan.addExtensions(
        SimpleExtensionDeclaration.newBuilder()
            .setExtensionType(
                SimpleExtensionDeclaration.ExtensionType.newBuilder()
                    .setExtensionUriReference(3)
                    .setTypeAnchor(LOGICAL_TYPE)
                    .setName("logical")));

    NamedStruct.Builder schema = NamedStruct.newBuilder();
    Type.Struct.Builder types = Type.Struct.newBuilder().setNullability(required(true));
    for (BaseColumn column : base) {
      schema.addNames(column.name);
      types.addTypes(SubstraitTypes.of(column.type, column.nullable, schema::addNames));
    }
    Rel input =
        Rel.newBuilder()
            .setRead(
                ReadRel.newBuilder()
                    .setBaseSchema(schema.setStruct(types))
                    .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(binding)))
            .build();
    if (!conditions.isEmpty()) {
      input =
          Rel.newBuilder()
              .setFilter(
                  FilterRel.newBuilder()
                      .setInput(input)
                      .setCondition(balanced(Function.AND, conditions)))
              .build();
    }

    RelRoot.Builder root = RelRoot.newBuilder();
    if (columns == null) {
      root.addAllNames(schema.getNamesList());
    } else {
      // The expressions follow the input's columns, so the emit selects them.
      ProjectRel.Builder project = ProjectRel.newBuilder().setInput(input);
      RelCommon.Emit.Builder emit = RelCommon.Emit.newBuilder();
      for (int i = 0; i < columns.length; i++) {
        BaseColumn column = base.get(columns[i]);
        project.addExpressions(field(column.position));
        emit.addOutputMapping(base.size() + i);
        root.addNames(column.name);
        SubstraitTypes.of(column.type, column.nullable, root::addNames);
      }
      input =
          Rel.newBuilder()
              .setProject(project.setCommon(RelCommon.newBuilder().setEmit(emit)))
              .build();
    }
    return plan.addRelations(PlanRel.newBuilder().setRoot(root.setInput(input))).build();
  }

  /** A reference to a column of the base schema. */
  static Expression field(int position) {
    return Expression.newBuilder()
        .setSelection(
            Expression.FieldReference.newBuilder()
                .setDirectReference(
                    Expression.ReferenceSegment.newBuilder()
                        .setStructField(
                            Expression.ReferenceSegment.StructField.newBuilder()
                                .setField(position)))
                .setRootReference(Expression.FieldReference.RootReference.getDefaultInstance()))
        .build();
  }

  /**
   * Combines operands with an associative function, {@code and} or {@code or}, as a balanced tree:
   * n operands nest about log2(n) calls deep rather than n. The library decodes an offered plan
   * with protobuf's nesting limit, which a chain of a few dozen calls exceeds.
   */
  static Expression balanced(Function function, List<Expression> operands) {
    if (operands.size() == 1) {
      return operands.get(0);
    }
    int middle = operands.size() / 2;
    return call(
        function,
        balanced(function, operands.subList(0, middle)),
        balanced(function, operands.subList(middle, operands.size())));
  }

  /** How deeply function calls nest in a condition: 0 for a column or a literal. */
  static int depth(Expression expression) {
    if (!expression.hasScalarFunction()) {
      return 0;
    }
    int deepest = 0;
    for (io.substrait.proto.FunctionArgument argument :
        expression.getScalarFunction().getArgumentsList()) {
      deepest = Math.max(deepest, depth(argument.getValue()));
    }
    return deepest + 1;
  }

  /** A call of a declared function, whose result is a nullable Boolean. */
  static Expression call(Function function, Expression... arguments) {
    Expression.ScalarFunction.Builder call =
        Expression.ScalarFunction.newBuilder()
            .setFunctionReference(function.anchor())
            .setOutputType(
                Type.newBuilder()
                    .setBool(Type.Boolean.newBuilder().setNullability(required(false))));
    for (Expression argument : arguments) {
      call.addArguments(io.substrait.proto.FunctionArgument.newBuilder().setValue(argument));
    }
    return Expression.newBuilder().setScalarFunction(call).build();
  }

  static Type.Nullability required(boolean required) {
    return required ? Type.Nullability.NULLABILITY_REQUIRED : Type.Nullability.NULLABILITY_NULLABLE;
  }

  /** The Substrait encoding of Analytics types ("Filters and types" in the connector contract). */
  static final class SubstraitTypes {
    private SubstraitTypes() {}

    /**
     * Encodes a type, adding the name of each struct field inside it, depth first, to {@code
     * names}.
     */
    static Type of(
        AnalyticsType type, boolean nullable, java.util.function.Consumer<String> names) {
      Type.Nullability n = required(!nullable);
      Type.Builder result = Type.newBuilder();
      switch (type.kind()) {
        case BOOLEAN:
          return result.setBool(Type.Boolean.newBuilder().setNullability(n)).build();
        case BYTE:
          return result.setI8(Type.I8.newBuilder().setNullability(n)).build();
        case SMALL_INT:
          return result.setI16(Type.I16.newBuilder().setNullability(n)).build();
        case INT:
          return result.setI32(Type.I32.newBuilder().setNullability(n)).build();
        case BIG_INT:
          return result.setI64(Type.I64.newBuilder().setNullability(n)).build();
        case FLOAT:
          return result.setFp32(Type.FP32.newBuilder().setNullability(n)).build();
        case DOUBLE:
          return result.setFp64(Type.FP64.newBuilder().setNullability(n)).build();
        case DECIMAL:
          {
            AnalyticsType.DecimalType decimal = (AnalyticsType.DecimalType) type;
            // Substrait's decimal holds 38 digits; a wider one is a logical type over its text.
            if (decimal.precision() > 38) {
              return logical(
                  "decimal",
                  "{\"precision\":" + decimal.precision() + ",\"scale\":" + decimal.scale() + "}",
                  string(),
                  nullable);
            }
            return result
                .setDecimal(
                    Type.Decimal.newBuilder()
                        .setPrecision(decimal.precision())
                        .setScale(decimal.scale())
                        .setNullability(n))
                .build();
          }
        case UNSIGNED_BYTE:
          return logical(
              "unsigned_byte",
              "{}",
              Type.newBuilder()
                  .setI16(Type.I16.newBuilder().setNullability(required(true)))
                  .build(),
              nullable);
        case UNSIGNED_SMALL_INT:
          return logical(
              "unsigned_smallint",
              "{}",
              Type.newBuilder()
                  .setI32(Type.I32.newBuilder().setNullability(required(true)))
                  .build(),
              nullable);
        case UNSIGNED_INT:
          return logical(
              "unsigned_int",
              "{}",
              Type.newBuilder()
                  .setI64(Type.I64.newBuilder().setNullability(required(true)))
                  .build(),
              nullable);
        case UNSIGNED_BIG_INT:
          return logical("unsigned_bigint", "{}", unsignedBigIntCarrier(), nullable);
        case TEXT:
          return result.setString(Type.String.newBuilder().setNullability(n)).build();
        case BLOB:
          return result.setBinary(Type.Binary.newBuilder().setNullability(n)).build();
        case DATE:
          return result.setDate(Type.Date.newBuilder().setNullability(n)).build();
        case TIME:
          return result
              .setPrecisionTime(Type.PrecisionTime.newBuilder().setPrecision(6).setNullability(n))
              .build();
        case TIMESTAMP:
          return result
              .setPrecisionTimestamp(
                  Type.PrecisionTimestamp.newBuilder().setPrecision(6).setNullability(n))
              .build();
        case TIMESTAMP_TZ:
          return result
              .setPrecisionTimestampTz(
                  Type.PrecisionTimestampTZ.newBuilder().setPrecision(6).setNullability(n))
              .build();
        case DURATION:
          return result
              .setIntervalDay(Type.IntervalDay.newBuilder().setPrecision(6).setNullability(n))
              .build();
        case INTERVAL:
          return result
              .setIntervalCompound(
                  Type.IntervalCompound.newBuilder().setPrecision(9).setNullability(n))
              .build();
        case ARRAY:
          {
            AnalyticsType.ArrayType array = (AnalyticsType.ArrayType) type;
            return result
                .setList(
                    Type.List.newBuilder()
                        .setType(of(array.elementType(), array.isElementNullable(), names))
                        .setNullability(n))
                .build();
          }
        case MAP:
          {
            AnalyticsType.MapType map = (AnalyticsType.MapType) type;
            return result
                .setMap(
                    Type.Map.newBuilder()
                        .setKey(of(map.keyType(), false, names))
                        .setValue(of(map.valueType(), map.isValueNullable(), names))
                        .setNullability(n))
                .build();
          }
        case STRUCT:
          {
            Type.Struct.Builder struct = Type.Struct.newBuilder().setNullability(n);
            for (AnalyticsType.Field field : ((AnalyticsType.StructType) type).fields()) {
              names.accept(field.name());
              struct.addTypes(of(field.type(), field.isNullable(), names));
            }
            return result.setStruct(struct).build();
          }
        case UUID:
          return logical("uuid", "{}", string(), nullable);
        case JSON:
          return logical("json", "{}", string(), nullable);
        case TIME_WITH_TIME_ZONE:
          return logical("timetz", "{}", string(), nullable);
        case YEAR:
          return logical(
              "year",
              "{}",
              Type.newBuilder()
                  .setI16(Type.I16.newBuilder().setNullability(required(true)))
                  .build(),
              nullable);
        case ENUM:
          {
            StringBuilder members = new StringBuilder("{\"members\":[");
            List<String> labels = ((AnalyticsType.EnumType) type).members();
            for (int i = 0; i < labels.size(); i++) {
              members.append(i == 0 ? "" : ",").append(jsonString(labels.get(i)));
            }
            return logical("enum", members.append("]}").toString(), string(), nullable);
          }
      }
      throw new IllegalArgumentException("unknown Analytics type kind " + type.kind());
    }

    /** The carrier of UnsignedBigInt: {@code decimal<20, 0>}. */
    static Type unsignedBigIntCarrier() {
      return Type.newBuilder()
          .setDecimal(
              Type.Decimal.newBuilder().setPrecision(20).setScale(0).setNullability(required(true)))
          .build();
    }

    private static Type string() {
      return Type.newBuilder()
          .setString(Type.String.newBuilder().setNullability(required(true)))
          .build();
    }

    /** An extension-encoded type: {@code logical<name, parameters, carrier>}. */
    private static Type logical(String name, String parameters, Type carrier, boolean nullable) {
      return Type.newBuilder()
          .setUserDefined(
              Type.UserDefined.newBuilder()
                  .setTypeReference(LOGICAL_TYPE)
                  .setNullability(required(!nullable))
                  .addTypeParameters(Type.Parameter.newBuilder().setString(name))
                  .addTypeParameters(Type.Parameter.newBuilder().setString(parameters))
                  .addTypeParameters(Type.Parameter.newBuilder().setDataType(carrier)))
          .build();
    }

    /** A JSON string, as {@code analytics-types} writes an Enum's members. */
    static String jsonString(String value) {
      StringBuilder result = new StringBuilder("\"");
      for (char c : value.toCharArray()) {
        if (c == '"' || c == '\\') {
          result.append('\\').append(c);
        } else if (c < 0x20) {
          result.append(String.format("\\u%04x", (int) c));
        } else {
          result.append(c);
        }
      }
      return result.append('"').toString();
    }
  }
}
