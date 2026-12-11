package com.scalar.db.analytics.connector;

import java.util.Objects;
import java.util.Optional;

/**
 * How a table metadata request was retrieved: the connector, the ADBC driver with ADBC access, and
 * the library version ("Retrieval info and determinism" in the connector contract). Comparisons of
 * table metadata never use it.
 */
public final class Retrieval {
  private final Component connector;
  private final Component adbcDriver;
  private final String libraryVersion;

  Retrieval(Component connector, Component adbcDriver, String libraryVersion) {
    this.connector = Objects.requireNonNull(connector, "connector");
    this.adbcDriver = adbcDriver;
    this.libraryVersion = Objects.requireNonNull(libraryVersion, "libraryVersion");
  }

  /** Returns the connector's name and version. */
  public Component connector() {
    return connector;
  }

  /** Returns the ADBC driver's name and version; absent with direct access. */
  public Optional<Component> adbcDriver() {
    return Optional.ofNullable(adbcDriver);
  }

  public String libraryVersion() {
    return libraryVersion;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof Retrieval)) {
      return false;
    }
    Retrieval that = (Retrieval) other;
    return connector.equals(that.connector)
        && Objects.equals(adbcDriver, that.adbcDriver)
        && libraryVersion.equals(that.libraryVersion);
  }

  @Override
  public int hashCode() {
    return Objects.hash(connector, adbcDriver, libraryVersion);
  }

  @Override
  public String toString() {
    return "Retrieval{connector="
        + connector
        + (adbcDriver == null ? "" : ", adbcDriver=" + adbcDriver)
        + ", libraryVersion="
        + libraryVersion
        + "}";
  }
}
