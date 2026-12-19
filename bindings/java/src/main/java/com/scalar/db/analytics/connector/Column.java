package com.scalar.db.analytics.connector;

import java.util.Objects;

/** One column of a table ("Table metadata" in the connector contract). */
public final class Column {
  private final String name;
  private final int ordinal;
  private final boolean nullable;
  private final Reported<String> sourceId;
  private final ColumnType type;

  Column(String name, int ordinal, boolean nullable, Reported<String> sourceId, ColumnType type) {
    this.name = Objects.requireNonNull(name, "name");
    this.ordinal = ordinal;
    this.nullable = nullable;
    this.sourceId = Objects.requireNonNull(sourceId, "sourceId");
    this.type = Objects.requireNonNull(type, "type");
  }

  /** Returns the name as the source spells it. */
  public String name() {
    return name;
  }

  /** Returns the column's position in the source's order, from 1 and without gaps. */
  public int ordinal() {
    return ordinal;
  }

  public boolean isNullable() {
    return nullable;
  }

  /** Returns the source's own identifier of the column ("Data Source identifiers"). */
  public Reported<String> sourceId() {
    return sourceId;
  }

  public ColumnType type() {
    return type;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof Column)) {
      return false;
    }
    Column that = (Column) other;
    return name.equals(that.name)
        && ordinal == that.ordinal
        && nullable == that.nullable
        && sourceId.equals(that.sourceId)
        && type.equals(that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, ordinal, nullable, sourceId, type);
  }

  @Override
  public String toString() {
    return "Column{"
        + ordinal
        + " "
        + name
        + ": "
        + type
        + (nullable ? "" : " NOT NULL")
        + ", sourceId="
        + sourceId
        + "}";
  }
}
