package com.scalar.db.analytics.connector;

import java.util.Objects;

/** A named, versioned component that retrieved metadata, such as the connector. */
public final class Component {
  private final String name;
  private final String version;

  Component(String name, String version) {
    this.name = Objects.requireNonNull(name, "name");
    this.version = Objects.requireNonNull(version, "version");
  }

  public String name() {
    return name;
  }

  public String version() {
    return version;
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof Component
        && name.equals(((Component) other).name)
        && version.equals(((Component) other).version);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, version);
  }

  @Override
  public String toString() {
    return name + " " + version;
  }
}
