package com.scalar.db.analytics.connector;

import io.substrait.proto.Expression;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Offered Substrait plans for the test Connector, as an adapter would build them. A plan reads a
 * table whose names select the read's behavior ({@code
 * crates/connector-sdk/src/test_connector.rs}). Except for {@link #readDecimals}, it reads the one
 * non-null 64-bit integer column {@code value}:
 * {@code batches, <n>} returns n batches of one row valued 0 to n - 1, {@code rows, <n>} one batch
 * of n rows, {@code fail} fails the first pull, {@code fail-after, <n>} fails after n batches,
 * {@code block} blocks the first pull until the read is stopped, and a table the Connector does not
 * know is unsupported.
 */
final class OfferedPlans {
  private OfferedPlans() {}

  /** A read of the table, which the test Connector pushes down completely. */
  static byte[] read(String... table) {
    return plan(readRel(table)).toByteArray();
  }

  /**
   * A read of the table with a projection, which the test Connector leaves to a local plan: a
   * partial pushdown.
   */
  static byte[] readAndProject(String... table) {
    Rel project =
        Rel.newBuilder()
            .setProject(
                ProjectRel.newBuilder()
                    .setCommon(
                        RelCommon.newBuilder()
                            .setEmit(RelCommon.Emit.newBuilder().addOutputMapping(1)))
                    .setInput(readRel(table))
                    .addExpressions(column(0)))
            .build();
    return plan(project).toByteArray();
  }

  /**
   * A read of nullable decimal columns of the test Connector's {@code values} table, of the given
   * names and precisions and each of scale 2, which the test Connector pushes down completely. Its
   * {@code decimals} read returns one batch in which each column holds 10.50, -10.50, and null, in
   * the narrowest Arrow decimal of its precision.
   */
  static byte[] readDecimals(Map<String, Integer> precisions) {
    NamedStruct.Builder schema = NamedStruct.newBuilder();
    Type.Struct.Builder types =
        Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
    precisions.forEach(
        (name, precision) -> {
          schema.addNames(name);
          types.addTypes(
              Type.newBuilder()
                  .setDecimal(
                      Type.Decimal.newBuilder()
                          .setPrecision(precision)
                          .setScale(2)
                          .setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
        });
    return plan(readRel(schema.setStruct(types).build(), "test", "decimals"), precisions.keySet())
        .toByteArray();
  }

  private static Plan plan(Rel input) {
    return plan(input, List.of("value"));
  }

  private static Plan plan(Rel input, Collection<String> names) {
    return Plan.newBuilder()
        .addRelations(
            PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(input).addAllNames(names)))
        .build();
  }

  private static Rel readRel(String... table) {
    Type bigint =
        Type.newBuilder()
            .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED))
            .build();
    return readRel(
        NamedStruct.newBuilder()
            .addNames("value")
            .setStruct(
                Type.Struct.newBuilder()
                    .addTypes(bigint)
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED))
            .build(),
        table);
  }

  private static Rel readRel(NamedStruct baseSchema, String... table) {
    return Rel.newBuilder()
        .setRead(
            ReadRel.newBuilder()
                .setBaseSchema(baseSchema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of(table))))
        .build();
  }

  /** A reference to the input column at a position. */
  private static Expression column(int position) {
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
}
