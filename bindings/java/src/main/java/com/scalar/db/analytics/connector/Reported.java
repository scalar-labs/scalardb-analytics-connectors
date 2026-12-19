package com.scalar.db.analytics.connector;

import java.util.Objects;
import java.util.Optional;

/**
 * An item of table metadata that the connector read ({@link Value}), could not read ({@link
 * Missing}), or never returns for its Connector ({@link NotOffered}). "Missing information" in the
 * connector contract defines them: a missing item makes its table incomplete and asserts nothing
 * about the item, while an item not offered leaves the table complete.
 *
 * <p>A missing item's reason may carry text from the Data Source, so {@link #toString()} leaves it
 * out.
 *
 * @param <T> the type of the item's value
 */
public abstract class Reported<T> {
  /** Which case this is; {@link #VALUE} is {@link Value}, and so on. */
  public enum Kind {
    VALUE(1),
    MISSING(2),
    NOT_OFFERED(3);

    /** The value of the C header's constant. */
    final int code;

    Kind(int code) {
      this.code = code;
    }
  }

  Reported() {}

  public abstract Kind kind();

  /** Returns the value if it was read. */
  public abstract Optional<T> value();

  /** An item that was read. */
  public static final class Value<T> extends Reported<T> {
    private final T value;

    Value(T value) {
      this.value = Objects.requireNonNull(value, "value");
    }

    @Override
    public Kind kind() {
      return Kind.VALUE;
    }

    @Override
    public Optional<T> value() {
      return Optional.of(value);
    }

    /** Returns the value. */
    public T get() {
      return value;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Value && value.equals(((Value<?>) other).value);
    }

    @Override
    public int hashCode() {
      return value.hashCode();
    }

    @Override
    public String toString() {
      return "Value[" + value + "]";
    }
  }

  /** An item that exists in principle but could not be read. */
  public static final class Missing<T> extends Reported<T> {
    private final String reason;

    Missing(String reason) {
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.MISSING;
    }

    @Override
    public Optional<T> value() {
      return Optional.empty();
    }

    /** Returns why the item could not be read; it may carry text from the Data Source. */
    public String reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Missing && reason.equals(((Missing<?>) other).reason);
    }

    @Override
    public int hashCode() {
      return reason.hashCode();
    }

    @Override
    public String toString() {
      return "Missing";
    }
  }

  /** An item that the connector never returns for its Connector. */
  public static final class NotOffered<T> extends Reported<T> {
    NotOffered() {}

    @Override
    public Kind kind() {
      return Kind.NOT_OFFERED;
    }

    @Override
    public Optional<T> value() {
      return Optional.empty();
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof NotOffered;
    }

    @Override
    public int hashCode() {
      return NotOffered.class.hashCode();
    }

    @Override
    public String toString() {
      return "NotOffered";
    }
  }
}
