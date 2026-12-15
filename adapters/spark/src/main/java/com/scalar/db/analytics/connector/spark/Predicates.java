package com.scalar.db.analytics.connector.spark;

import com.google.protobuf.ByteString;
import com.scalar.db.analytics.connector.AnalyticsType;
import com.scalar.db.analytics.connector.spark.OfferedPlans.Function;
import io.substrait.proto.Expression;
import io.substrait.proto.Type;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.apache.spark.sql.connector.expressions.Literal;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Translates Spark's V2 predicates into Substrait conditions over a table's base schema ("Filters
 * and types" in the connector contract). A predicate is translated whole or not at all, so that a
 * condition under NOT keeps its meaning; one that is not stays in Spark only.
 *
 * <p>A comparison is offered only where Spark compares the mapped type as the Analytics type
 * defines its comparison ("Comparison" in the type model), as the README's type mapping records:
 * equality and order for most types; equality only for Uuid, Enum, Json, and Year; nothing for
 * TimeWithTimeZone, Interval, nested types, and decimals with a negative scale. An operand is a
 * column of the table or a literal of exactly the column's Spark type, with no cast between them.
 */
final class Predicates {
  /** The canonical text of a time, as the adapter maps Time; its order is the times' order. */
  private static final Pattern TIME =
      Pattern.compile("([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]\\.[0-9]{6}");

  /** The canonical text of a UUID: lowercase hexadecimal in groups of 8, 4, 4, 4, and 12. */
  private static final Pattern UUID =
      Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

  private static final BigInteger UNSIGNED_BIG_INT_MAX =
      BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

  /**
   * The deepest nesting of function calls offered in one condition. With at most {@link
   * #MAX_CONDITIONS} conditions, AND-ed as a balanced tree, an offered plan nests at most 24 calls
   * deep, within the nesting limit of the library's protobuf decoder (100 messages, about three
   * per call). A deeper condition stays in Spark.
   */
  static final int MAX_CONDITION_DEPTH = 16;

  /** The most conditions offered in one plan; the filters after them stay in Spark. */
  static final int MAX_CONDITIONS = 256;

  /** The comparisons offered for a column. */
  enum Comparisons {
    NONE,
    EQUALITY,
    ORDER
  }

  private final Map<String, BaseColumn> columns;

  /**
   * @param columns the base schema's columns that Spark sees, by name
   */
  Predicates(Map<String, BaseColumn> columns) {
    this.columns = columns;
  }

  /**
   * Returns the condition of a predicate, or empty if it is not offered: when a part of it is not,
   * or its function calls nest deeper than {@link #MAX_CONDITION_DEPTH}.
   */
  Optional<Expression> translate(Predicate predicate) {
    return translateWhole(predicate)
        .filter(condition -> OfferedPlans.depth(condition) <= MAX_CONDITION_DEPTH);
  }

  private Optional<Expression> translateWhole(Predicate predicate) {
    String name = predicate.name();
    org.apache.spark.sql.connector.expressions.Expression[] children = predicate.children();
    switch (name) {
      case "AND":
      case "OR":
        {
          Optional<Expression> left = translateChild(children[0]);
          Optional<Expression> right = translateChild(children[1]);
          if (left.isEmpty() || right.isEmpty()) {
            return Optional.empty();
          }
          return Optional.of(
              OfferedPlans.call(
                  name.equals("AND") ? Function.AND : Function.OR, left.get(), right.get()));
        }
      case "NOT":
        return translateChild(children[0]).map(child -> OfferedPlans.call(Function.NOT, child));
      case "IS_NULL":
      case "IS_NOT_NULL":
        return column(children[0])
            .map(column ->
                OfferedPlans.call(
                    name.equals("IS_NULL") ? Function.IS_NULL : Function.IS_NOT_NULL,
                    OfferedPlans.field(column.position)));
      case "=":
        return comparison(Function.EQUAL, children[0], children[1]);
      case "<>":
        return comparison(Function.NOT_EQUAL, children[0], children[1]);
      case "<":
        return comparison(Function.LESS, children[0], children[1]);
      case "<=":
        return comparison(Function.LESS_OR_EQUAL, children[0], children[1]);
      case ">":
        return comparison(Function.GREATER, children[0], children[1]);
      case ">=":
        return comparison(Function.GREATER_OR_EQUAL, children[0], children[1]);
      case "<=>":
        return nullSafeEqual(children[0], children[1]);
      case "IN":
        {
          // `x IN (a, b)` is `x = a OR x = b`. A null among the values makes a row that matches
          // none of them null rather than false, but a comparison with null is not offered, so
          // neither is such an IN.
          List<Expression> equals = new ArrayList<>();
          for (int i = 1; i < children.length; i++) {
            Optional<Expression> equal = comparison(Function.EQUAL, children[0], children[i]);
            if (equal.isEmpty()) {
              return Optional.empty();
            }
            equals.add(equal.get());
          }
          return equals.isEmpty()
              ? Optional.empty()
              : Optional.of(OfferedPlans.balanced(Function.OR, equals));
        }
      default:
        return Optional.empty();
    }
  }

  private Optional<Expression> translateChild(
      org.apache.spark.sql.connector.expressions.Expression child) {
    return child instanceof Predicate ? translateWhole((Predicate) child) : Optional.empty();
  }

  /** {@code a <=> b}: true when both are null or both equal, never null. */
  private Optional<Expression> nullSafeEqual(
      org.apache.spark.sql.connector.expressions.Expression left,
      org.apache.spark.sql.connector.expressions.Expression right) {
    Optional<BaseColumn> leftColumn = column(left);
    Optional<BaseColumn> rightColumn = column(right);
    if (leftColumn.isPresent() && isNullLiteral(right)) {
      return Optional.of(
          OfferedPlans.call(Function.IS_NULL, OfferedPlans.field(leftColumn.get().position)));
    }
    if (rightColumn.isPresent() && isNullLiteral(left)) {
      return Optional.of(
          OfferedPlans.call(Function.IS_NULL, OfferedPlans.field(rightColumn.get().position)));
    }
    Optional<Expression> equal = comparison(Function.EQUAL, left, right);
    if (equal.isEmpty()) {
      return Optional.empty();
    }
    if (leftColumn.isPresent() && rightColumn.isPresent()) {
      Expression a = OfferedPlans.field(leftColumn.get().position);
      Expression b = OfferedPlans.field(rightColumn.get().position);
      return Optional.of(
          OfferedPlans.call(
              Function.OR,
              OfferedPlans.call(
                  Function.AND,
                  OfferedPlans.call(Function.IS_NULL, a),
                  OfferedPlans.call(Function.IS_NULL, b)),
              OfferedPlans.call(
                  Function.AND,
                  OfferedPlans.call(
                      Function.AND,
                      OfferedPlans.call(Function.IS_NOT_NULL, a),
                      OfferedPlans.call(Function.IS_NOT_NULL, b)),
                  equal.get())));
    }
    // A column and a non-null literal: equal, and false rather than null for a null column.
    BaseColumn column = leftColumn.orElseGet(rightColumn::get);
    return Optional.of(
        OfferedPlans.call(
            Function.AND,
            OfferedPlans.call(Function.IS_NOT_NULL, OfferedPlans.field(column.position)),
            equal.get()));
  }

  /**
   * A comparison of a column with a literal of its Spark type, in either order, or of two columns
   * of the same Analytics type.
   */
  private Optional<Expression> comparison(
      Function function,
      org.apache.spark.sql.connector.expressions.Expression left,
      org.apache.spark.sql.connector.expressions.Expression right) {
    Optional<BaseColumn> leftColumn = column(left);
    Optional<BaseColumn> rightColumn = column(right);
    BaseColumn typed;
    if (leftColumn.isPresent()) {
      typed = leftColumn.get();
    } else if (rightColumn.isPresent()) {
      typed = rightColumn.get();
    } else {
      return Optional.empty();
    }
    boolean equality = function == Function.EQUAL || function == Function.NOT_EQUAL;
    Comparisons offered = comparisons(typed.type);
    if (offered == Comparisons.NONE || (!equality && offered != Comparisons.ORDER)) {
      return Optional.empty();
    }
    if (leftColumn.isPresent() && rightColumn.isPresent()) {
      if (!leftColumn.get().type.equals(rightColumn.get().type)) {
        return Optional.empty();
      }
      return Optional.of(
          OfferedPlans.call(
              function,
              OfferedPlans.field(leftColumn.get().position),
              OfferedPlans.field(rightColumn.get().position)));
    }
    Optional<Expression> leftOperand = operand(left, typed);
    Optional<Expression> rightOperand = operand(right, typed);
    if (leftOperand.isEmpty() || rightOperand.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(OfferedPlans.call(function, leftOperand.get(), rightOperand.get()));
  }

  /** A column reference, or a literal typed by {@code column}. */
  private Optional<Expression> operand(
      org.apache.spark.sql.connector.expressions.Expression expression, BaseColumn column) {
    Optional<BaseColumn> reference = column(expression);
    if (reference.isPresent()) {
      return Optional.of(OfferedPlans.field(reference.get().position));
    }
    if (!(expression instanceof Literal)) {
      return Optional.empty();
    }
    Literal<?> literal = (Literal<?>) expression;
    if (literal.value() == null || !literal.dataType().equals(column.sparkType.orElse(null))) {
      return Optional.empty();
    }
    return literal(column.type, literal.value())
        .map(value -> Expression.newBuilder().setLiteral(value).build());
  }

  /** The column a reference names: a top-level column Spark sees, not a field inside one. */
  private Optional<BaseColumn> column(
      org.apache.spark.sql.connector.expressions.Expression expression) {
    if (!(expression instanceof NamedReference)) {
      return Optional.empty();
    }
    String[] names = ((NamedReference) expression).fieldNames();
    return names.length == 1 ? Optional.ofNullable(columns.get(names[0])) : Optional.empty();
  }

  private static boolean isNullLiteral(
      org.apache.spark.sql.connector.expressions.Expression expression) {
    return expression instanceof Literal && ((Literal<?>) expression).value() == null;
  }

  /** The comparisons the adapter offers for a column of a type. */
  static Comparisons comparisons(AnalyticsType type) {
    switch (type.kind()) {
      case BOOLEAN:
      case BYTE:
      case SMALL_INT:
      case INT:
      case BIG_INT:
      case UNSIGNED_BYTE:
      case UNSIGNED_SMALL_INT:
      case UNSIGNED_INT:
      case UNSIGNED_BIG_INT:
      case FLOAT:
      case DOUBLE:
      case TEXT:
      case BLOB:
      case DATE:
      case TIME:
      case TIMESTAMP:
      case TIMESTAMP_TZ:
      case DURATION:
        return Comparisons.ORDER;
      case DECIMAL:
        {
          AnalyticsType.DecimalType decimal = (AnalyticsType.DecimalType) type;
          return decimal.scale() >= 0 && decimal.precision() <= 38
              ? Comparisons.ORDER
              : Comparisons.NONE;
        }
      // Their order is not defined.
      case UUID:
      case ENUM:
      case JSON:
      case YEAR:
        return Comparisons.EQUALITY;
      default:
        return Comparisons.NONE;
    }
  }

  /**
   * Encodes a Spark literal, in Spark's internal representation of the column's Spark type, as a
   * literal of the column's Analytics type, or returns empty when the Analytics type holds no such
   * value or the literal's comparison would differ.
   */
  static Optional<Expression.Literal> literal(AnalyticsType type, Object value) {
    Expression.Literal.Builder literal = Expression.Literal.newBuilder();
    switch (type.kind()) {
      case BOOLEAN:
        return Optional.of(literal.setBoolean((Boolean) value).build());
      case BYTE:
        return Optional.of(literal.setI8((Byte) value).build());
      case SMALL_INT:
        return Optional.of(literal.setI16((Short) value).build());
      case INT:
        return Optional.of(literal.setI32((Integer) value).build());
      case BIG_INT:
        return Optional.of(literal.setI64((Long) value).build());
      case FLOAT:
        return Optional.of(literal.setFp32((Float) value).build());
      case DOUBLE:
        return Optional.of(literal.setFp64((Double) value).build());
      case UNSIGNED_BYTE:
        {
          short number = (Short) value;
          return number < 0 || number > 0xff
              ? Optional.empty()
              : Optional.of(logical(type, Expression.Literal.newBuilder().setI16(number)));
        }
      case UNSIGNED_SMALL_INT:
        {
          int number = (Integer) value;
          return number < 0 || number > 0xffff
              ? Optional.empty()
              : Optional.of(logical(type, Expression.Literal.newBuilder().setI32(number)));
        }
      case UNSIGNED_INT:
        {
          long number = (Long) value;
          return number < 0 || number > 0xffffffffL
              ? Optional.empty()
              : Optional.of(logical(type, Expression.Literal.newBuilder().setI64(number)));
        }
      case UNSIGNED_BIG_INT:
        {
          BigInteger number = ((Decimal) value).toJavaBigDecimal().toBigIntegerExact();
          if (number.signum() < 0 || number.compareTo(UNSIGNED_BIG_INT_MAX) > 0) {
            return Optional.empty();
          }
          return Optional.of(
              logical(type, Expression.Literal.newBuilder().setDecimal(decimal(number, 20, 0))));
        }
      case DECIMAL:
        {
          AnalyticsType.DecimalType decimal = (AnalyticsType.DecimalType) type;
          // The literal has the column's Spark type, so its scale is the column's.
          BigInteger unscaled =
              ((Decimal) value).toJavaBigDecimal().setScale(decimal.scale()).unscaledValue();
          return Optional.of(
              literal.setDecimal(decimal(unscaled, decimal.precision(), decimal.scale())).build());
        }
      case TEXT:
        return Optional.of(literal.setString(value.toString()).build());
      case BLOB:
        return Optional.of(literal.setBinary(ByteString.copyFrom((byte[]) value)).build());
      case DATE:
        return Optional.of(literal.setDate((Integer) value).build());
      case TIME:
        {
          String text = ((UTF8String) value).toString();
          if (!TIME.matcher(text).matches()) {
            return Optional.empty();
          }
          long micros =
              (Long.parseLong(text.substring(0, 2)) * 3600
                          + Long.parseLong(text.substring(3, 5)) * 60
                          + Long.parseLong(text.substring(6, 8)))
                      * 1_000_000L
                  + Long.parseLong(text.substring(9));
          return Optional.of(
              literal
                  .setPrecisionTime(
                      Expression.Literal.PrecisionTime.newBuilder()
                          .setPrecision(6)
                          .setValue(micros))
                  .build());
        }
      case TIMESTAMP:
        return Optional.of(
            literal
                .setPrecisionTimestamp(
                    Expression.Literal.PrecisionTimestamp.newBuilder()
                        .setPrecision(6)
                        .setValue((Long) value))
                .build());
      case TIMESTAMP_TZ:
        return Optional.of(
            literal
                .setPrecisionTimestampTz(
                    Expression.Literal.PrecisionTimestamp.newBuilder()
                        .setPrecision(6)
                        .setValue((Long) value))
                .build());
      case DURATION:
        {
          // Days, seconds, and microseconds, each with the duration's sign.
          long micros = (Long) value;
          long days = micros / 86_400_000_000L;
          long rest = micros % 86_400_000_000L;
          if (days != (int) days) {
            return Optional.empty();
          }
          return Optional.of(
              literal
                  .setIntervalDayToSecond(
                      Expression.Literal.IntervalDayToSecond.newBuilder()
                          .setDays((int) days)
                          .setSeconds((int) (rest / 1_000_000L))
                          .setPrecision(6)
                          .setSubseconds(rest % 1_000_000L))
                  .build());
        }
      case UUID:
        {
          String text = value.toString();
          return UUID.matcher(text).matches()
              ? Optional.of(logical(type, Expression.Literal.newBuilder().setString(text)))
              : Optional.empty();
        }
      case ENUM:
        {
          String text = value.toString();
          return ((AnalyticsType.EnumType) type).members().contains(text)
              ? Optional.of(logical(type, Expression.Literal.newBuilder().setString(text)))
              : Optional.empty();
        }
      case JSON:
        return Optional.of(
            logical(type, Expression.Literal.newBuilder().setString(value.toString())));
      case YEAR:
        return Optional.of(logical(type, Expression.Literal.newBuilder().setI16((Short) value)));
      default:
        return Optional.empty();
    }
  }

  /** A literal of an extension-encoded type: its carrier's value in the struct form. */
  private static Expression.Literal logical(
      AnalyticsType type, Expression.Literal.Builder carrier) {
    Type.UserDefined declared =
        OfferedPlans.SubstraitTypes.of(type, false, name -> {}).getUserDefined();
    return Expression.Literal.newBuilder()
        .setUserDefined(
            Expression.Literal.UserDefined.newBuilder()
                .setTypeReference(declared.getTypeReference())
                .addAllTypeParameters(declared.getTypeParametersList())
                .setStruct(Expression.Literal.Struct.newBuilder().addFields(carrier)))
        .build();
  }

  /** A decimal literal: the unscaled value as 16 bytes of little-endian two's complement. */
  private static Expression.Literal.Decimal decimal(BigInteger unscaled, int precision, int scale) {
    byte[] bigEndian = unscaled.toByteArray();
    byte[] bytes = new byte[16];
    byte fill = (byte) (unscaled.signum() < 0 ? 0xff : 0);
    for (int i = 0; i < 16; i++) {
      bytes[i] = i < bigEndian.length ? bigEndian[bigEndian.length - 1 - i] : fill;
    }
    return Expression.Literal.Decimal.newBuilder()
        .setValue(ByteString.copyFrom(bytes))
        .setPrecision(precision)
        .setScale(scale)
        .build();
  }

  /**
   * Translates each predicate on its own, keeping the ones offered, up to {@link #MAX_CONDITIONS}.
   */
  List<Expression> translateAll(Predicate[] predicates, List<Predicate> offered) {
    List<Expression> conditions = new ArrayList<>();
    for (Predicate predicate : predicates) {
      if (conditions.size() == MAX_CONDITIONS) {
        break;
      }
      translate(predicate)
          .ifPresent(condition -> {
            conditions.add(condition);
            offered.add(predicate);
          });
    }
    return conditions;
  }
}
