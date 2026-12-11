package com.scalar.db.analytics.connector;

import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/** The settings the connector library receives once per process at initialization. */
public final class LibrarySettings {
  private final Path adbcDriverDirectory;
  private final Path odbcDriverDirectory;

  private LibrarySettings(Builder builder) {
    this.adbcDriverDirectory = builder.adbcDriverDirectory;
    this.odbcDriverDirectory = builder.odbcDriverDirectory;
  }

  /** Returns a builder of settings with no directory configured. */
  public static Builder builder() {
    return new Builder();
  }

  /** Returns the directory from which ADBC drivers are loaded, if configured. */
  public Optional<Path> adbcDriverDirectory() {
    return Optional.ofNullable(adbcDriverDirectory);
  }

  /** Returns the directory from which ODBC drivers are loaded, if configured. */
  public Optional<Path> odbcDriverDirectory() {
    return Optional.ofNullable(odbcDriverDirectory);
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof LibrarySettings)) {
      return false;
    }
    LibrarySettings settings = (LibrarySettings) other;
    return Objects.equals(adbcDriverDirectory, settings.adbcDriverDirectory)
        && Objects.equals(odbcDriverDirectory, settings.odbcDriverDirectory);
  }

  @Override
  public int hashCode() {
    return Objects.hash(adbcDriverDirectory, odbcDriverDirectory);
  }

  @Override
  public String toString() {
    return "LibrarySettings{adbcDriverDirectory="
        + adbcDriverDirectory
        + ", odbcDriverDirectory="
        + odbcDriverDirectory
        + "}";
  }

  /** Builds {@link LibrarySettings}. */
  public static final class Builder {
    private Path adbcDriverDirectory;
    private Path odbcDriverDirectory;

    private Builder() {}

    /** Sets the directory from which ADBC drivers are loaded. */
    public Builder adbcDriverDirectory(Path directory) {
      this.adbcDriverDirectory = Objects.requireNonNull(directory, "directory");
      return this;
    }

    /** Sets the directory from which ODBC drivers are loaded. */
    public Builder odbcDriverDirectory(Path directory) {
      this.odbcDriverDirectory = Objects.requireNonNull(directory, "directory");
      return this;
    }

    public LibrarySettings build() {
      return new LibrarySettings(this);
    }
  }
}
