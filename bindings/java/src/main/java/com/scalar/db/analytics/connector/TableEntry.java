package com.scalar.db.analytics.connector;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One entry of a table list: a table ({@link Item}), or a range whose tables could not be read
 * ({@link Unreadable}), which does not mean that the range is empty ("Missing information" in the
 * connector contract).
 *
 * <p>A table is a sequence of names: its namespace's names, then its own.
 */
public abstract class TableEntry {
  /** Which case this is; {@link #ITEM} is {@link Item}, and so on. */
  public enum Kind {
    ITEM(1),
    UNREADABLE(2);

    /** The value of the C header's constant. */
    final int code;

    Kind(int code) {
      this.code = code;
    }
  }

  TableEntry() {}

  public abstract Kind kind();

  /** A table. */
  public static final class Item extends TableEntry {
    private final List<String> table;
    private final TableKind tableKind;
    private final String otherKind;

    /** {@code otherKind} is set exactly when the kind is {@link TableKind#OTHER}. */
    Item(List<String> table, TableKind tableKind, String otherKind) {
      this.table = List.copyOf(table);
      this.tableKind = Objects.requireNonNull(tableKind, "tableKind");
      this.otherKind = otherKind;
    }

    @Override
    public Kind kind() {
      return Kind.ITEM;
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

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Item)) {
        return false;
      }
      Item that = (Item) other;
      return table.equals(that.table)
          && tableKind == that.tableKind
          && Objects.equals(otherKind, that.otherKind);
    }

    @Override
    public int hashCode() {
      return Objects.hash(table, tableKind, otherKind);
    }

    @Override
    public String toString() {
      return "TableEntry.Item"
          + table
          + "{"
          + tableKind
          + (otherKind == null ? "" : " " + otherKind)
          + "}";
    }
  }

  /**
   * A range whose tables could not be read. Its reason may carry text from the Data Source, so
   * {@link #toString()} leaves it out.
   */
  public static final class Unreadable extends TableEntry {
    private final List<String> scope;
    private final String reason;

    Unreadable(List<String> scope, String reason) {
      this.scope = List.copyOf(scope);
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.UNREADABLE;
    }

    /** Returns the names of the range that could not be read. */
    public List<String> scope() {
      return scope;
    }

    /** Returns why the range could not be read; it may carry text from the Data Source. */
    public String reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Unreadable
          && scope.equals(((Unreadable) other).scope)
          && reason.equals(((Unreadable) other).reason);
    }

    @Override
    public int hashCode() {
      return Objects.hash(scope, reason);
    }

    @Override
    public String toString() {
      return "TableEntry.Unreadable" + scope;
    }
  }
}
