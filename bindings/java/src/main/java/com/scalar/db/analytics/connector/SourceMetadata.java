package com.scalar.db.analytics.connector;

import java.util.Objects;

/**
 * A connector's source metadata for one table: a JSON document whose shape only that connector
 * knows, described by the JSON Schema in its static information ("Table metadata" in the connector
 * contract), and the name of the connector.
 *
 * <p>The document is what the connector read from the source's catalog, such as comments, so
 * {@link #toString()} leaves it out.
 */
public final class SourceMetadata {
  private final String connector;
  private final String json;

  SourceMetadata(String connector, String json) {
    this.connector = Objects.requireNonNull(connector, "connector");
    this.json = Objects.requireNonNull(json, "json");
  }

  /** Returns the name of the connector that produced the document. */
  public String connector() {
    return connector;
  }

  /** Returns the JSON document as text. */
  public String json() {
    return json;
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof SourceMetadata
        && connector.equals(((SourceMetadata) other).connector)
        && json.equals(((SourceMetadata) other).json);
  }

  @Override
  public int hashCode() {
    return Objects.hash(connector, json);
  }

  @Override
  public String toString() {
    return "SourceMetadata{connector=" + connector + ", " + json.length() + " characters}";
  }
}
