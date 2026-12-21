package com.scalar.db.analytics.connector;

import java.util.List;
import java.util.Objects;

/**
 * One entry of a namespace list: a namespace ({@link Item}), or a range whose namespaces could not
 * be read ({@link Unreadable}), which does not mean that the range is empty ("Missing information"
 * in the connector contract).
 *
 * <p>A namespace is a sequence of names with no fixed depth; for a source with catalogs, the first
 * name is the catalog.
 */
public abstract class NamespaceEntry {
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

  NamespaceEntry() {}

  public abstract Kind kind();

  /** A namespace. */
  public static final class Item extends NamespaceEntry {
    private final List<String> namespace;

    Item(List<String> namespace) {
      this.namespace = List.copyOf(namespace);
    }

    @Override
    public Kind kind() {
      return Kind.ITEM;
    }

    /** Returns the namespace's names. */
    public List<String> namespace() {
      return namespace;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Item && namespace.equals(((Item) other).namespace);
    }

    @Override
    public int hashCode() {
      return namespace.hashCode();
    }

    @Override
    public String toString() {
      return "NamespaceEntry.Item" + namespace;
    }
  }

  /**
   * A range whose namespaces could not be read. Its reason may carry text from the Data Source, so
   * {@link #toString()} leaves it out.
   */
  public static final class Unreadable extends NamespaceEntry {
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
      return "NamespaceEntry.Unreadable" + scope;
    }
  }
}
