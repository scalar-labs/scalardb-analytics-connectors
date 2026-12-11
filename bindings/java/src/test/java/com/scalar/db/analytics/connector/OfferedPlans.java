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
import java.util.List;

/**
 * Offered Substrait plans for the test Connector, as an adapter would build them. Every plan reads
 * the one non-null 64-bit integer column {@code value} of a table whose names select the read's
 * behavior ({@code crates/connector-sdk/src/test_connector.rs}): {@code batches, <n>} returns n
 * batches of one row valued 0 to n - 1, {@code rows, <n>} one batch of n rows, {@code fail} fails
 * the first pull, {@code fail-after, <n>} fails after n batches, {@code block} blocks the first pull
 * until the read is stopped, and a table the Connector does not know is unsupported.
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

  private static Plan plan(Rel input) {
    return Plan.newBuilder()
        .addRelations(
            PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(input).addNames("value")))
        .build();
  }

  private static Rel readRel(String... table) {
    Type bigint =
        Type.newBuilder()
            .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED))
            .build();
    return Rel.newBuilder()
        .setRead(
            ReadRel.newBuilder()
                .setBaseSchema(
                    NamedStruct.newBuilder()
                        .addNames("value")
                        .setStruct(
                            Type.Struct.newBuilder()
                                .addTypes(bigint)
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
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
