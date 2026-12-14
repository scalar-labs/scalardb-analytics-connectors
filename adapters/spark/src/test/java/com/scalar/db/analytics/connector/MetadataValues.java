package com.scalar.db.analytics.connector;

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
}
