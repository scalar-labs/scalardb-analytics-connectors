package com.scalar.db.analytics.connector;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The record of one requested table, in one of the states of "Missing information" in the connector
 * contract:
 *
 * <ul>
 *   <li>{@link Kind#COMPLETE} and {@link Kind#INCOMPLETE}: the table was read ({@link Read}); an
 *       incomplete one has a missing item, which asserts nothing about that item.
 *   <li>{@link Kind#DOES_NOT_EXIST}: the connector confirmed that the table does not exist ({@link
 *       DoesNotExist}); only this state means a dropped table.
 *   <li>{@link Kind#PERMISSION_DENIED}: the table exists, and the credential lacks the privilege to
 *       read it ({@link PermissionDenied}).
 *   <li>{@link Kind#NOT_FOUND}: the table was not found, and whether it exists is unknown, because
 *       the catalog silently omits tables without privilege ({@link NotFound}).
 * </ul>
 *
 * <p>A reason may carry text from the Data Source, so {@link #toString()} leaves it out.
 */
public abstract class TableRecord {
  /** The state of the table. */
  public enum Kind {
    COMPLETE(1),
    INCOMPLETE(2),
    DOES_NOT_EXIST(3),
    PERMISSION_DENIED(4),
    NOT_FOUND(5);

    /** The value of the C header's constant. */
    final int code;

    Kind(int code) {
      this.code = code;
    }
  }

  private final List<String> table;

  TableRecord(List<String> table) {
    this.table = List.copyOf(table);
  }

  public abstract Kind kind();

  /** Returns the requested table's names. */
  public List<String> table() {
    return table;
  }

  /** A table that was read, completely or not. */
  public static final class Read extends TableRecord {
    private final boolean complete;
    private final TableMetadata tableMetadata;
    private final SourceMetadata sourceMetadata;
    private final Instant readAt;

    Read(
        List<String> table,
        boolean complete,
        TableMetadata tableMetadata,
        SourceMetadata sourceMetadata,
        Instant readAt) {
      super(table);
      this.complete = complete;
      this.tableMetadata = Objects.requireNonNull(tableMetadata, "tableMetadata");
      this.sourceMetadata = Objects.requireNonNull(sourceMetadata, "sourceMetadata");
      this.readAt = Objects.requireNonNull(readAt, "readAt");
    }

    /** Returns {@link Kind#COMPLETE} or {@link Kind#INCOMPLETE}. */
    @Override
    public Kind kind() {
      return complete ? Kind.COMPLETE : Kind.INCOMPLETE;
    }

    /** Returns whether no item is missing. */
    public boolean isComplete() {
      return complete;
    }

    public TableMetadata tableMetadata() {
      return tableMetadata;
    }

    public SourceMetadata sourceMetadata() {
      return sourceMetadata;
    }

    /** Returns when the connector read the source's catalog for the table. */
    public Instant readAt() {
      return readAt;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Read)) {
        return false;
      }
      Read that = (Read) other;
      return table().equals(that.table())
          && complete == that.complete
          && tableMetadata.equals(that.tableMetadata)
          && sourceMetadata.equals(that.sourceMetadata)
          && readAt.equals(that.readAt);
    }

    @Override
    public int hashCode() {
      return Objects.hash(table(), complete, tableMetadata, sourceMetadata, readAt);
    }

    @Override
    public String toString() {
      return "TableRecord.Read{"
          + kind()
          + ", "
          + tableMetadata
          + ", "
          + sourceMetadata
          + ", readAt="
          + readAt
          + "}";
    }
  }

  /** A table that the connector confirmed does not exist. */
  public static final class DoesNotExist extends TableRecord {
    DoesNotExist(List<String> table) {
      super(table);
    }

    @Override
    public Kind kind() {
      return Kind.DOES_NOT_EXIST;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof DoesNotExist && table().equals(((DoesNotExist) other).table());
    }

    @Override
    public int hashCode() {
      return table().hashCode();
    }

    @Override
    public String toString() {
      return "TableRecord.DoesNotExist" + table();
    }
  }

  /** A table that exists, which the credential lacks the privilege to read. */
  public static final class PermissionDenied extends TableRecord {
    private final String reason;

    PermissionDenied(List<String> table, String reason) {
      super(table);
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.PERMISSION_DENIED;
    }

    /** Returns why the table could not be read; it may carry text from the Data Source. */
    public String reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof PermissionDenied
          && table().equals(((PermissionDenied) other).table())
          && reason.equals(((PermissionDenied) other).reason);
    }

    @Override
    public int hashCode() {
      return Objects.hash(table(), reason);
    }

    @Override
    public String toString() {
      return "TableRecord.PermissionDenied" + table();
    }
  }

  /** A table that was not found, whose existence is unknown. */
  public static final class NotFound extends TableRecord {
    private final String reason;

    NotFound(List<String> table, String reason) {
      super(table);
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.NOT_FOUND;
    }

    /** Returns why the table was not found; it may carry text from the Data Source. */
    public String reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof NotFound
          && table().equals(((NotFound) other).table())
          && reason.equals(((NotFound) other).reason);
    }

    @Override
    public int hashCode() {
      return Objects.hash(table(), reason);
    }

    @Override
    public String toString() {
      return "TableRecord.NotFound" + table();
    }
  }
}
