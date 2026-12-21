package com.scalar.db.analytics.connector;

import java.time.Instant;
import java.util.List;

/**
 * Builds metadata values that only the binding's JNI layer creates, for the cases of the adapter's
 * type mapping that the test Connector's fixtures do not hold, such as a decimal wider than
 * Spark's. It sits in the binding's package for its constructors.
 */
public final class MetadataValues {
  private MetadataValues() {}

  public static AnalyticsType decimal(int precision, int scale) {
    return new AnalyticsType.DecimalType(precision, scale);
  }

  public static AnalyticsType array(AnalyticsType element, boolean elementNullable) {
    return new AnalyticsType.ArrayType(element, elementNullable);
  }

  public static AnalyticsType map(AnalyticsType key, AnalyticsType value, boolean valueNullable) {
    return new AnalyticsType.MapType(key, value, valueNullable);
  }

  public static AnalyticsType struct(AnalyticsType.Field... fields) {
    return new AnalyticsType.StructType(List.of(fields));
  }

  public static AnalyticsType.Field field(String name, AnalyticsType type, boolean nullable) {
    return new AnalyticsType.Field(name, type, nullable);
  }

  public static AnalyticsType enumeration(String... members) {
    return new AnalyticsType.EnumType(List.of(members));
  }

  /** A column of a mapped type, named as its Data Source type. */
  public static Column column(String name, int ordinal, AnalyticsType type) {
    return new Column(
        name, ordinal, true, new Reported.NotOffered<>(), new ColumnType.Mapped(name, type));
  }

  /** A column of a mapped type that may or may not hold nulls. */
  public static Column column(String name, int ordinal, AnalyticsType type, boolean nullable) {
    return new Column(
        name, ordinal, nullable, new Reported.NotOffered<>(), new ColumnType.Mapped(name, type));
  }

  /** A complete table of the test Connector with these columns. */
  public static TableRecord.Read table(List<String> names, Column... columns) {
    return new TableRecord.Read(
        names,
        true,
        new TableMetadata(
            names,
            TableKind.TABLE,
            null,
            new Reported.NotOffered<>(),
            List.of(columns),
            false,
            new Reported.NotOffered<>()),
        new SourceMetadata("test", "{}"),
        Instant.EPOCH);
  }

  public static NamespaceEntry namespace(String... names) {
    return new NamespaceEntry.Item(List.of(names));
  }

  /** A namespace range that could not be read, with a reason as a source would give it. */
  public static NamespaceEntry unreadableNamespaces(String... scope) {
    return new NamespaceEntry.Unreadable(List.of(scope), "no privilege on " + List.of(scope));
  }
}
