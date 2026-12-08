package com.scalar.db.analytics.connector;

/**
 * The entry points of the JNI library, implemented in {@code crates/connector-api-jni}. Apart from
 * {@link #openConnectorApi}, each calls the C API function of the same name and throws a {@link
 * ConnectorException} for the error it returns. They are callable once {@link ConnectorLibrary} has
 * loaded the JNI library and opened the connector library.
 */
final class NativeMethods {
  private NativeMethods() {}

  /**
   * Opens the connector library file at an absolute path, once per process.
   *
   * @throws UnsatisfiedLinkError if the file is not a connector library of this binding's version
   * @throws IllegalStateException if a connector library is already open
   */
  static native void openConnectorApi(String libraryFile);

  /** {@code library_initialize}; a null directory is not configured. */
  static native void libraryInitialize(String adbcDriverDirectory, String odbcDriverDirectory);

  /** {@code library_is_initialized}. */
  static native boolean libraryIsInitialized();

  /** {@code library_shutdown}. */
  static native void libraryShutdown();
}
