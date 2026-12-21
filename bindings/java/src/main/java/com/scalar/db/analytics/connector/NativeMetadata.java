package com.scalar.db.analytics.connector;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.function.ToIntFunction;

/**
 * The factories the JNI library calls to convert a metadata result, implemented in {@code
 * crates/connector-api-jni/src/metadata.rs}; each takes the fields of one C structure. The JNI
 * library passes the fields that the structure's state uses, and has checked the states it reads
 * by. The values that only select an enumeration constant are checked here: a value outside the C
 * header's constants, which "Metadata structures" in the connector contract calls a newer contract,
 * throws {@link ConnectorException} of kind {@link ErrorKind#INTERNAL}, as the JNI library does.
 */
final class NativeMetadata {
  private NativeMetadata() {}

  static NamespaceEntry namespaceItem(String[] namespace) {
    return new NamespaceEntry.Item(List.of(namespace));
  }

  static NamespaceEntry namespaceUnreadable(String[] scope, String reason) {
    return new NamespaceEntry.Unreadable(List.of(scope), reason);
  }

  static TableEntry tableItem(String[] table, int kind, String otherKind) {
    TableKind tableKind = tableKind(kind, otherKind);
    return new TableEntry.Item(List.of(table), tableKind, otherKind(tableKind, otherKind));
  }

  static TableEntry tableUnreadable(String[] scope, String reason) {
    return new TableEntry.Unreadable(List.of(scope), reason);
  }

  /** The ADBC driver's name and version are both null with direct access. */
  static TableMetadataResult tableMetadataResult(
      TableRecord[] records,
      String connectorName,
      String connectorVersion,
      String adbcDriverName,
      String adbcDriverVersion,
      String libraryVersion) {
    return new TableMetadataResult(
        List.of(records),
        new Retrieval(
            new Component(connectorName, connectorVersion),
            adbcDriverName == null ? null : new Component(adbcDriverName, adbcDriverVersion),
            libraryVersion));
  }

  static TableRecord readRecord(
      boolean complete,
      String[] table,
      TableMetadata tableMetadata,
      String sourceConnector,
      String sourceDocument,
      long readAtMicroseconds) {
    return new TableRecord.Read(
        List.of(table),
        complete,
        tableMetadata,
        new SourceMetadata(sourceConnector, sourceDocument),
        Instant.EPOCH.plus(readAtMicroseconds, ChronoUnit.MICROS));
  }

  static TableRecord doesNotExist(String[] table) {
    return new TableRecord.DoesNotExist(List.of(table));
  }

  static TableRecord permissionDenied(String[] table, String reason) {
    return new TableRecord.PermissionDenied(List.of(table), reason);
  }

  static TableRecord notFound(String[] table, String reason) {
    return new TableRecord.NotFound(List.of(table), reason);
  }

  /**
   * The constraints are set for {@link Reported.Kind#VALUE}, and the missing reason for {@link
   * Reported.Kind#MISSING}.
   */
  static TableMetadata tableMetadata(
      String[] table,
      int kind,
      String otherKind,
      Reported<String> sourceId,
      Column[] columns,
      boolean columnsMayBeHidden,
      int constraintsState,
      String constraintsMissingReason,
      Constraint[] constraints) {
    TableKind tableKind = tableKind(kind, otherKind);
    return new TableMetadata(
        List.of(table),
        tableKind,
        otherKind(tableKind, otherKind),
        sourceId,
        List.of(columns),
        columnsMayBeHidden,
        reported(
            constraintsState,
            constraints == null ? null : List.of(constraints),
            constraintsMissingReason,
            "constraints"));
  }

  static Reported<String> reportedText(int state, String value, String missingReason) {
    return reported(state, value, missingReason, "reported text");
  }

  static Column column(
      String name, int ordinal, boolean nullable, Reported<String> sourceId, ColumnType type) {
    return new Column(name, ordinal, nullable, sourceId, type);
  }

  static ColumnType mappedType(String dataSourceType, AnalyticsType analyticsType) {
    return new ColumnType.Mapped(dataSourceType, analyticsType);
  }

  static ColumnType unsupportedType(String dataSourceType, int reason) {
    return new ColumnType.Unsupported(
        dataSourceType,
        ofCode(UnsupportedReason.values(), value -> value.code, reason, "unsupported reason"));
  }

  static ColumnType unreadType(String reason) {
    return new ColumnType.Unread(reason);
  }

  /** A kind without parameters; the JNI library passes every other kind here. */
  static AnalyticsType simpleType(int kind) {
    AnalyticsType.Kind typeKind =
        ofCode(AnalyticsType.Kind.values(), value -> value.code, kind, "Analytics type kind");
    if (typeKind.hasParameters()) {
      throw unexpected(typeKind + " Analytics type without its parameters");
    }
    return AnalyticsType.of(typeKind);
  }

  static AnalyticsType decimalType(int precision, int scale) {
    return new AnalyticsType.DecimalType(precision, scale);
  }

  static AnalyticsType arrayType(AnalyticsType elementType, boolean elementNullable) {
    return new AnalyticsType.ArrayType(elementType, elementNullable);
  }

  static AnalyticsType mapType(
      AnalyticsType keyType, AnalyticsType valueType, boolean valueNullable) {
    return new AnalyticsType.MapType(keyType, valueType, valueNullable);
  }

  static AnalyticsType structType(AnalyticsType.Field[] fields) {
    return new AnalyticsType.StructType(List.of(fields));
  }

  static AnalyticsType.Field field(String name, AnalyticsType type, boolean nullable) {
    return new AnalyticsType.Field(name, type, nullable);
  }

  static AnalyticsType enumType(String[] members) {
    return new AnalyticsType.EnumType(List.of(members));
  }

  static Constraint primaryKey(String name, boolean enforced, String[] columns) {
    return new Constraint.PrimaryKey(name, enforced, List.of(columns));
  }

  static Constraint unique(
      String name, boolean enforced, String[] columns, int uniqueKind, String condition) {
    return new Constraint.Unique(
        name,
        enforced,
        List.of(columns),
        ofCode(UniqueKind.values(), value -> value.code, uniqueKind, "unique kind"),
        condition);
  }

  static Constraint foreignKey(
      String name,
      boolean enforced,
      String[] columns,
      String[] referencedTable,
      String[] referencedColumns) {
    return new Constraint.ForeignKey(
        name, enforced, List.of(columns), List.of(referencedTable), List.of(referencedColumns));
  }

  static Constraint check(String name, boolean enforced, String expression) {
    return new Constraint.Check(name, enforced, expression);
  }

  /** A table kind, whose other kind is set for {@link TableKind#OTHER}. */
  private static TableKind tableKind(int kind, String otherKind) {
    TableKind tableKind = ofCode(TableKind.values(), value -> value.code, kind, "table kind");
    if (tableKind == TableKind.OTHER && otherKind == null) {
      throw unexpected("an OTHER table kind without its term");
    }
    return tableKind;
  }

  /** The other kind, which is ignored for a kind other than {@link TableKind#OTHER}. */
  private static String otherKind(TableKind tableKind, String otherKind) {
    return tableKind == TableKind.OTHER ? otherKind : null;
  }

  /** A reported item: the value is set for {@code VALUE}, and the reason for {@code MISSING}. */
  private static <T> Reported<T> reported(int state, T value, String missingReason, String what) {
    switch (ofCode(Reported.Kind.values(), kind -> kind.code, state, what + " state")) {
      case VALUE:
        if (value == null) {
          throw unexpected(what + " with a value state and no value");
        }
        return new Reported.Value<>(value);
      case MISSING:
        if (missingReason == null) {
          throw unexpected(what + " with a missing state and no reason");
        }
        return new Reported.Missing<>(missingReason);
      default:
        return new Reported.NotOffered<>();
    }
  }

  /** Returns the constant with a C header value. */
  private static <E extends Enum<E>> E ofCode(
      E[] values, ToIntFunction<E> code, int value, String what) {
    for (E constant : values) {
      if (code.applyAsInt(constant) == value) {
        return constant;
      }
    }
    // The C value is unsigned.
    throw unexpected("an unknown " + what + " " + Integer.toUnsignedString(value));
  }

  /** The error for C API output that breaks the header's rules, as the JNI library throws it. */
  private static ConnectorException unexpected(String output) {
    return new ConnectorException(
        ErrorKind.INTERNAL.code, false, "the connector library returned " + output, null, null);
  }
}
