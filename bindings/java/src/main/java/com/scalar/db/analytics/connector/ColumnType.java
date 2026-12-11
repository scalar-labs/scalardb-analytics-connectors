package com.scalar.db.analytics.connector;

import java.util.Objects;

/**
 * How a column's type was observed: a Data Source type mapped to an Analytics type ({@link
 * Mapped}), a Data Source type with no Analytics type ({@link Unsupported}, "Unsupported columns" in
 * the connector contract), or a type that could not be read ({@link Unread}).
 */
public abstract class ColumnType {
  /** Which case this is; {@link #MAPPED} is {@link Mapped}, and so on. */
  public enum Kind {
    MAPPED(1),
    UNSUPPORTED(2),
    UNREAD(3);

    /** The value of the C header's constant. */
    final int code;

    Kind(int code) {
      this.code = code;
    }
  }

  ColumnType() {}

  public abstract Kind kind();

  /** A Data Source type that maps to an Analytics type. */
  public static final class Mapped extends ColumnType {
    private final String dataSourceType;
    private final AnalyticsType analyticsType;

    Mapped(String dataSourceType, AnalyticsType analyticsType) {
      this.dataSourceType = Objects.requireNonNull(dataSourceType, "dataSourceType");
      this.analyticsType = Objects.requireNonNull(analyticsType, "analyticsType");
    }

    @Override
    public Kind kind() {
      return Kind.MAPPED;
    }

    /** Returns the type as the source names it. */
    public String dataSourceType() {
      return dataSourceType;
    }

    public AnalyticsType analyticsType() {
      return analyticsType;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Mapped
          && dataSourceType.equals(((Mapped) other).dataSourceType)
          && analyticsType.equals(((Mapped) other).analyticsType);
    }

    @Override
    public int hashCode() {
      return Objects.hash(dataSourceType, analyticsType);
    }

    @Override
    public String toString() {
      return dataSourceType + " -> " + analyticsType;
    }
  }

  /** A Data Source type that was read but has no Analytics type. */
  public static final class Unsupported extends ColumnType {
    private final String dataSourceType;
    private final UnsupportedReason reason;

    Unsupported(String dataSourceType, UnsupportedReason reason) {
      this.dataSourceType = Objects.requireNonNull(dataSourceType, "dataSourceType");
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.UNSUPPORTED;
    }

    /** Returns the type as the source names it. */
    public String dataSourceType() {
      return dataSourceType;
    }

    public UnsupportedReason reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Unsupported
          && dataSourceType.equals(((Unsupported) other).dataSourceType)
          && reason == ((Unsupported) other).reason;
    }

    @Override
    public int hashCode() {
      return Objects.hash(dataSourceType, reason);
    }

    @Override
    public String toString() {
      return dataSourceType + " -> unsupported (" + reason + ")";
    }
  }

  /**
   * A type that could not be read, which makes the table incomplete. The reason may carry text from
   * the Data Source, so {@link #toString()} leaves it out.
   */
  public static final class Unread extends ColumnType {
    private final String reason;

    Unread(String reason) {
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.UNREAD;
    }

    /** Returns why the type could not be read; it may carry text from the Data Source. */
    public String reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Unread && reason.equals(((Unread) other).reason);
    }

    @Override
    public int hashCode() {
      return reason.hashCode();
    }

    @Override
    public String toString() {
      return "unread";
    }
  }
}
