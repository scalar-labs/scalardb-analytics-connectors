package com.scalar.db.analytics.connector;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The source-independent metadata of one table that exists ("Table metadata" in the connector
 * contract): its kind, source identifier, columns in ordinal order, whether the catalog may hide
 * columns, and constraints in kind, name, and columns order.
 */
public final class TableMetadata {
  private final List<String> table;
  private final TableKind tableKind;
  private final String otherKind;
  private final Reported<String> sourceId;
  private final List<Column> columns;
  private final boolean columnsMayBeHidden;
  private final Reported<List<Constraint>> constraints;

  TableMetadata(
      List<String> table,
      TableKind tableKind,
      String otherKind,
      Reported<String> sourceId,
      List<Column> columns,
      boolean columnsMayBeHidden,
      Reported<List<Constraint>> constraints) {
    this.table = List.copyOf(table);
    this.tableKind = Objects.requireNonNull(tableKind, "tableKind");
    this.otherKind = otherKind;
    this.sourceId = Objects.requireNonNull(sourceId, "sourceId");
    this.columns = List.copyOf(columns);
    this.columnsMayBeHidden = columnsMayBeHidden;
    this.constraints = Objects.requireNonNull(constraints, "constraints");
  }

  /** Returns the table's names. */
  public List<String> table() {
    return table;
  }

  public TableKind tableKind() {
    return tableKind;
  }

  /** Returns the source's own term for a kind of {@link TableKind#OTHER}. */
  public Optional<String> otherKind() {
    return Optional.ofNullable(otherKind);
  }

  /** Returns the source's own identifier of the table ("Data Source identifiers"). */
  public Reported<String> sourceId() {
    return sourceId;
  }

  /** Returns the columns in ordinal order. */
  public List<Column> columns() {
    return columns;
  }

  /**
   * Returns whether the catalog may silently omit columns the credential lacks the privilege for,
   * in which case the table is incomplete.
   */
  public boolean columnsMayBeHidden() {
    return columnsMayBeHidden;
  }

  /** Returns the constraints in kind, name, and columns order. */
  public Reported<List<Constraint>> constraints() {
    return constraints;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof TableMetadata)) {
      return false;
    }
    TableMetadata that = (TableMetadata) other;
    return table.equals(that.table)
        && tableKind == that.tableKind
        && Objects.equals(otherKind, that.otherKind)
        && sourceId.equals(that.sourceId)
        && columns.equals(that.columns)
        && columnsMayBeHidden == that.columnsMayBeHidden
        && constraints.equals(that.constraints);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        table, tableKind, otherKind, sourceId, columns, columnsMayBeHidden, constraints);
  }

  @Override
  public String toString() {
    return "TableMetadata{table="
        + table
        + ", kind="
        + tableKind
        + (otherKind == null ? "" : " " + otherKind)
        + ", sourceId="
        + sourceId
        + ", columns="
        + columns
        + (columnsMayBeHidden ? ", columns may be hidden" : "")
        + ", constraints="
        + constraints
        + "}";
  }
}
