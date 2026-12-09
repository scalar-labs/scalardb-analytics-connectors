package com.scalar.db.analytics.connector;

import java.util.List;
import java.util.Objects;

/**
 * The result of a table metadata request: one record per requested table, in request order, and
 * how the request was retrieved.
 */
public final class TableMetadataResult {
  private final List<TableRecord> records;
  private final Retrieval retrieval;

  TableMetadataResult(List<TableRecord> records, Retrieval retrieval) {
    this.records = List.copyOf(records);
    this.retrieval = Objects.requireNonNull(retrieval, "retrieval");
  }

  /** Returns one record per requested table, in request order. */
  public List<TableRecord> records() {
    return records;
  }

  public Retrieval retrieval() {
    return retrieval;
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof TableMetadataResult
        && records.equals(((TableMetadataResult) other).records)
        && retrieval.equals(((TableMetadataResult) other).retrieval);
  }

  @Override
  public int hashCode() {
    return Objects.hash(records, retrieval);
  }

  @Override
  public String toString() {
    return "TableMetadataResult{records=" + records + ", " + retrieval + "}";
  }
}
