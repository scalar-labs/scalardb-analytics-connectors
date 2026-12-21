package com.scalar.db.analytics.connector;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * An Analytics type, as the Analytics type model defines it ({@code docs/analytics-types.md}).
 *
 * <p>A kind with parameters is a subclass of its own: {@link DecimalType}, {@link ArrayType},
 * {@link MapType}, {@link StructType}, and {@link EnumType}. Every other kind is a {@link
 * SimpleType}, one constant per kind, such as {@link #BIG_INT}.
 */
public abstract class AnalyticsType {
  /** The kind of an Analytics type, with the C header's values. */
  public enum Kind {
    BOOLEAN(1),
    BYTE(2),
    SMALL_INT(3),
    INT(4),
    BIG_INT(5),
    FLOAT(6),
    DOUBLE(7),
    DECIMAL(8),
    TEXT(9),
    BLOB(10),
    DATE(11),
    TIME(12),
    TIMESTAMP(13),
    TIMESTAMP_TZ(14),
    DURATION(15),
    INTERVAL(16),
    ARRAY(17),
    MAP(18),
    STRUCT(19),
    UUID(20),
    JSON(21),
    ENUM(22),
    YEAR(23),
    TIME_WITH_TIME_ZONE(24),
    UNSIGNED_BYTE(25),
    UNSIGNED_SMALL_INT(26),
    UNSIGNED_INT(27),
    UNSIGNED_BIG_INT(28);

    /** The value of the C header's constant. */
    final int code;

    Kind(int code) {
      this.code = code;
    }

    /** Returns whether a type of this kind has parameters, and so a class of its own. */
    public boolean hasParameters() {
      return this == DECIMAL || this == ARRAY || this == MAP || this == STRUCT || this == ENUM;
    }
  }

  /** The constant of each kind without parameters; filled before the constants below. */
  private static final Map<Kind, SimpleType> SIMPLE = new EnumMap<>(Kind.class);

  public static final AnalyticsType BOOLEAN = simple(Kind.BOOLEAN);
  public static final AnalyticsType BYTE = simple(Kind.BYTE);
  public static final AnalyticsType SMALL_INT = simple(Kind.SMALL_INT);
  public static final AnalyticsType INT = simple(Kind.INT);
  public static final AnalyticsType BIG_INT = simple(Kind.BIG_INT);
  public static final AnalyticsType FLOAT = simple(Kind.FLOAT);
  public static final AnalyticsType DOUBLE = simple(Kind.DOUBLE);
  public static final AnalyticsType TEXT = simple(Kind.TEXT);
  public static final AnalyticsType BLOB = simple(Kind.BLOB);
  public static final AnalyticsType DATE = simple(Kind.DATE);
  public static final AnalyticsType TIME = simple(Kind.TIME);
  public static final AnalyticsType TIMESTAMP = simple(Kind.TIMESTAMP);
  public static final AnalyticsType TIMESTAMP_TZ = simple(Kind.TIMESTAMP_TZ);
  public static final AnalyticsType DURATION = simple(Kind.DURATION);
  public static final AnalyticsType INTERVAL = simple(Kind.INTERVAL);
  public static final AnalyticsType UUID = simple(Kind.UUID);
  public static final AnalyticsType JSON = simple(Kind.JSON);
  public static final AnalyticsType YEAR = simple(Kind.YEAR);
  public static final AnalyticsType TIME_WITH_TIME_ZONE = simple(Kind.TIME_WITH_TIME_ZONE);
  public static final AnalyticsType UNSIGNED_BYTE = simple(Kind.UNSIGNED_BYTE);
  public static final AnalyticsType UNSIGNED_SMALL_INT = simple(Kind.UNSIGNED_SMALL_INT);
  public static final AnalyticsType UNSIGNED_INT = simple(Kind.UNSIGNED_INT);
  public static final AnalyticsType UNSIGNED_BIG_INT = simple(Kind.UNSIGNED_BIG_INT);

  AnalyticsType() {}

  public abstract Kind kind();

  private static SimpleType simple(Kind kind) {
    SimpleType type = new SimpleType(kind);
    SIMPLE.put(kind, type);
    return type;
  }

  /**
   * Returns the constant of a kind without parameters.
   *
   * @throws IllegalArgumentException for a kind with parameters
   */
  public static AnalyticsType of(Kind kind) {
    AnalyticsType type = SIMPLE.get(Objects.requireNonNull(kind, "kind"));
    if (type == null) {
      throw new IllegalArgumentException(kind + " has parameters");
    }
    return type;
  }

  /** A kind without parameters; one instance per kind. */
  public static final class SimpleType extends AnalyticsType {
    private final Kind kind;

    private SimpleType(Kind kind) {
      this.kind = kind;
    }

    @Override
    public Kind kind() {
      return kind;
    }

    @Override
    public String toString() {
      return kind.name();
    }
  }

  /** A decimal number with a precision and a scale, which may be negative. */
  public static final class DecimalType extends AnalyticsType {
    private final int precision;
    private final int scale;

    DecimalType(int precision, int scale) {
      this.precision = precision;
      this.scale = scale;
    }

    @Override
    public Kind kind() {
      return Kind.DECIMAL;
    }

    public int precision() {
      return precision;
    }

    public int scale() {
      return scale;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof DecimalType
          && precision == ((DecimalType) other).precision
          && scale == ((DecimalType) other).scale;
    }

    @Override
    public int hashCode() {
      return Objects.hash(precision, scale);
    }

    @Override
    public String toString() {
      return "DECIMAL(" + precision + ", " + scale + ")";
    }
  }

  /** A list of elements of one type. */
  public static final class ArrayType extends AnalyticsType {
    private final AnalyticsType elementType;
    private final boolean elementNullable;

    ArrayType(AnalyticsType elementType, boolean elementNullable) {
      this.elementType = Objects.requireNonNull(elementType, "elementType");
      this.elementNullable = elementNullable;
    }

    @Override
    public Kind kind() {
      return Kind.ARRAY;
    }

    public AnalyticsType elementType() {
      return elementType;
    }

    public boolean isElementNullable() {
      return elementNullable;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof ArrayType
          && elementType.equals(((ArrayType) other).elementType)
          && elementNullable == ((ArrayType) other).elementNullable;
    }

    @Override
    public int hashCode() {
      return Objects.hash(elementType, elementNullable);
    }

    @Override
    public String toString() {
      return "ARRAY<" + elementType + (elementNullable ? "" : " NOT NULL") + ">";
    }
  }

  /** A map from keys of one type, which are never null, to values of another. */
  public static final class MapType extends AnalyticsType {
    private final AnalyticsType keyType;
    private final AnalyticsType valueType;
    private final boolean valueNullable;

    MapType(AnalyticsType keyType, AnalyticsType valueType, boolean valueNullable) {
      this.keyType = Objects.requireNonNull(keyType, "keyType");
      this.valueType = Objects.requireNonNull(valueType, "valueType");
      this.valueNullable = valueNullable;
    }

    @Override
    public Kind kind() {
      return Kind.MAP;
    }

    public AnalyticsType keyType() {
      return keyType;
    }

    public AnalyticsType valueType() {
      return valueType;
    }

    public boolean isValueNullable() {
      return valueNullable;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof MapType)) {
        return false;
      }
      MapType that = (MapType) other;
      return keyType.equals(that.keyType)
          && valueType.equals(that.valueType)
          && valueNullable == that.valueNullable;
    }

    @Override
    public int hashCode() {
      return Objects.hash(keyType, valueType, valueNullable);
    }

    @Override
    public String toString() {
      return "MAP<" + keyType + ", " + valueType + (valueNullable ? "" : " NOT NULL") + ">";
    }
  }

  /** A sequence of named fields. */
  public static final class StructType extends AnalyticsType {
    private final List<Field> fields;

    StructType(List<Field> fields) {
      this.fields = List.copyOf(fields);
    }

    @Override
    public Kind kind() {
      return Kind.STRUCT;
    }

    public List<Field> fields() {
      return fields;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof StructType && fields.equals(((StructType) other).fields);
    }

    @Override
    public int hashCode() {
      return fields.hashCode();
    }

    @Override
    public String toString() {
      return fields.stream().map(Field::toString).collect(Collectors.joining(", ", "STRUCT<", ">"));
    }
  }

  /** One of a fixed list of text members. */
  public static final class EnumType extends AnalyticsType {
    private final List<String> members;

    EnumType(List<String> members) {
      this.members = List.copyOf(members);
    }

    @Override
    public Kind kind() {
      return Kind.ENUM;
    }

    public List<String> members() {
      return members;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof EnumType && members.equals(((EnumType) other).members);
    }

    @Override
    public int hashCode() {
      return members.hashCode();
    }

    @Override
    public String toString() {
      return "ENUM" + members;
    }
  }

  /** A named field of a {@link StructType}. */
  public static final class Field {
    private final String name;
    private final AnalyticsType type;
    private final boolean nullable;

    Field(String name, AnalyticsType type, boolean nullable) {
      this.name = Objects.requireNonNull(name, "name");
      this.type = Objects.requireNonNull(type, "type");
      this.nullable = nullable;
    }

    public String name() {
      return name;
    }

    public AnalyticsType type() {
      return type;
    }

    public boolean isNullable() {
      return nullable;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Field)) {
        return false;
      }
      Field that = (Field) other;
      return name.equals(that.name) && type.equals(that.type) && nullable == that.nullable;
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, type, nullable);
    }

    @Override
    public String toString() {
      return name + ": " + type + (nullable ? "" : " NOT NULL");
    }
  }
}
