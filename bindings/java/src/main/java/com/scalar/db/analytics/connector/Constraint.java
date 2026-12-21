package com.scalar.db.analytics.connector;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One constraint of a table: a primary key, a unique constraint or unique index, a foreign key, or
 * a CHECK constraint ("Constraints" in the connector contract). Each has a name and whether the
 * source enforces it; conditions and expressions are in the source's notation, uninterpreted.
 *
 * <p>{@link #toString()} shows the whole constraint, conditions and expressions included: they are
 * schema, defined by DDL like table and column names, not values derived from user data.
 */
public abstract class Constraint {
  /** Which case this is; {@link #PRIMARY_KEY} is {@link PrimaryKey}, and so on. */
  public enum Kind {
    PRIMARY_KEY(1),
    UNIQUE(2),
    FOREIGN_KEY(3),
    CHECK(4);

    /** The value of the C header's constant. */
    final int code;

    Kind(int code) {
      this.code = code;
    }
  }

  private final String name;
  private final boolean enforced;

  Constraint(String name, boolean enforced) {
    this.name = Objects.requireNonNull(name, "name");
    this.enforced = enforced;
  }

  public abstract Kind kind();

  public String name() {
    return name;
  }

  /** Returns whether the source enforces the constraint; a declared-only one is not enforced. */
  public boolean isEnforced() {
    return enforced;
  }

  /** Compares what every constraint has, for the subclasses' {@code equals}. */
  boolean sameNameAndEnforcement(Constraint other) {
    return name.equals(other.name) && enforced == other.enforced;
  }

  /** Describes what every constraint has, for the subclasses' {@code toString}. */
  String describe(String details) {
    return kind() + " " + name + details + (enforced ? "" : " NOT ENFORCED");
  }

  /** A primary key. */
  public static final class PrimaryKey extends Constraint {
    private final List<String> columns;

    PrimaryKey(String name, boolean enforced, List<String> columns) {
      super(name, enforced);
      this.columns = List.copyOf(columns);
    }

    @Override
    public Kind kind() {
      return Kind.PRIMARY_KEY;
    }

    /** Returns the key's columns in order. */
    public List<String> columns() {
      return columns;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof PrimaryKey
          && sameNameAndEnforcement((Constraint) other)
          && columns.equals(((PrimaryKey) other).columns);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name(), isEnforced(), columns);
    }

    @Override
    public String toString() {
      return describe(" " + columns);
    }
  }

  /** A unique constraint or unique index, with the condition of a partial index. */
  public static final class Unique extends Constraint {
    private final List<String> columns;
    private final UniqueKind uniqueKind;
    private final String condition;

    Unique(
        String name,
        boolean enforced,
        List<String> columns,
        UniqueKind uniqueKind,
        String condition) {
      super(name, enforced);
      this.columns = List.copyOf(columns);
      this.uniqueKind = Objects.requireNonNull(uniqueKind, "uniqueKind");
      this.condition = condition;
    }

    @Override
    public Kind kind() {
      return Kind.UNIQUE;
    }

    /** Returns the unique columns in order. */
    public List<String> columns() {
      return columns;
    }

    /** Returns whether uniqueness comes from a declared constraint or a unique index. */
    public UniqueKind uniqueKind() {
      return uniqueKind;
    }

    /**
     * Returns the condition of a partial unique index in the source's notation; uniqueness holds
     * only for rows that satisfy it.
     */
    public Optional<String> condition() {
      return Optional.ofNullable(condition);
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Unique)) {
        return false;
      }
      Unique that = (Unique) other;
      return sameNameAndEnforcement(that)
          && columns.equals(that.columns)
          && uniqueKind == that.uniqueKind
          && Objects.equals(condition, that.condition);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name(), isEnforced(), columns, uniqueKind, condition);
    }

    @Override
    public String toString() {
      return describe(
          " "
              + uniqueKind
              + " "
              + columns
              + (condition == null ? "" : " WHERE " + condition));
    }
  }

  /** A foreign key, referencing a table of the same Data Source. */
  public static final class ForeignKey extends Constraint {
    private final List<String> columns;
    private final List<String> referencedTable;
    private final List<String> referencedColumns;

    ForeignKey(
        String name,
        boolean enforced,
        List<String> columns,
        List<String> referencedTable,
        List<String> referencedColumns) {
      super(name, enforced);
      this.columns = List.copyOf(columns);
      this.referencedTable = List.copyOf(referencedTable);
      this.referencedColumns = List.copyOf(referencedColumns);
    }

    @Override
    public Kind kind() {
      return Kind.FOREIGN_KEY;
    }

    /** Returns the referencing columns in order. */
    public List<String> columns() {
      return columns;
    }

    /** Returns the referenced table's names. */
    public List<String> referencedTable() {
      return referencedTable;
    }

    /** Returns the referenced columns, in the order of {@link #columns()}. */
    public List<String> referencedColumns() {
      return referencedColumns;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof ForeignKey)) {
        return false;
      }
      ForeignKey that = (ForeignKey) other;
      return sameNameAndEnforcement(that)
          && columns.equals(that.columns)
          && referencedTable.equals(that.referencedTable)
          && referencedColumns.equals(that.referencedColumns);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name(), isEnforced(), columns, referencedTable, referencedColumns);
    }

    @Override
    public String toString() {
      return describe(" " + columns + " REFERENCES " + referencedTable + referencedColumns);
    }
  }

  /** A CHECK constraint. */
  public static final class Check extends Constraint {
    private final String expression;

    Check(String name, boolean enforced, String expression) {
      super(name, enforced);
      this.expression = Objects.requireNonNull(expression, "expression");
    }

    @Override
    public Kind kind() {
      return Kind.CHECK;
    }

    /** Returns the expression in the source's notation. */
    public String expression() {
      return expression;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Check
          && sameNameAndEnforcement((Constraint) other)
          && expression.equals(((Check) other).expression);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name(), isEnforced(), expression);
    }

    @Override
    public String toString() {
      return describe(" (" + expression + ")");
    }
  }
}
