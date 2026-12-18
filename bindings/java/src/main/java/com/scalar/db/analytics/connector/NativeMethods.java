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

  /** {@code static_information}: the JSON document. */
  static native String staticInformation();

  /**
   * {@code data_source_open}; returns the handle. Option {@code i} is {@code optionKeys[i]} with
   * the UTF-8 value {@code optionValues[i]}, which the caller erases afterwards. A timeout of 0
   * sets no limit.
   */
  static native long dataSourceOpen(
      String connector,
      String[] optionKeys,
      byte[][] optionValues,
      long connectionTimeoutMilliseconds);

  /** {@code data_source_close}, on an open handle with no call running on it. */
  static native void dataSourceClose(long dataSource);

  /** {@code session_open}; returns the handle. */
  static native long sessionOpen(long dataSource);

  /** {@code session_close}, on an open handle with no call running on it. */
  static native void sessionClose(long session);

  /** {@code cancellation_create}; returns the handle. */
  static native long cancellationCreate();

  /** {@code cancellation_cancel}, on an open handle that is not freed during the call. */
  static native void cancellationCancel(long cancellation);

  /** {@code cancellation_free}, on an open handle with no request or cancel running with it. */
  static native void cancellationFree(long cancellation);

  /**
   * {@code namespace_list}. A null filter matches every name, a cancellation of 0 is none, and a
   * timeout of 0 sets no limit.
   */
  static native NamespaceEntry[] namespaceList(
      long session, String[] namespaces, long timeoutMilliseconds, long cancellation);

  /** {@code table_list}; as {@link #namespaceList}. */
  static native TableEntry[] tableList(
      long session,
      String[] namespaces,
      String[] tables,
      long timeoutMilliseconds,
      long cancellation);

  /** {@code table_metadata}, for tables given by their names; otherwise as {@link #namespaceList}. */
  static native TableMetadataResult tableMetadata(
      long session, String[][] tables, long timeoutMilliseconds, long cancellation);

  /** {@code plan_pushdown}, converted eagerly; the result is freed before this returns. */
  static native PushdownResult planPushdown(long session, byte[] offeredPlan);

  /** {@code remote_execution_encode}; the library's copy is freed before this returns. */
  static native byte[] remoteExecutionEncode(long remoteExecution);

  /** {@code remote_execution_restore}; returns the handle. */
  static native long remoteExecutionRestore(long session, byte[] encoded);

  /** {@code remote_execution_free}, on an open handle with no call running on it. */
  static native void remoteExecutionFree(long remoteExecution);

  /**
   * {@code read_start} into the released {@code ArrowArrayStream} at {@code stream}; returns the
   * operation handle. On success the stream is the caller's; on failure nothing is left to release,
   * and a structure that holds a live stream is refused untouched. A timeout of 0 sets no limit.
   */
  static native long readStart(
      long session, long remoteExecution, long timeoutMilliseconds, long stream);

  /** Releases the {@code ArrowArrayStream} at {@code stream} through its callback if it is live. */
  static native void streamRelease(long stream);

  /** {@code operation_cancel}, on an open handle that is not closed during the call. */
  static native void operationCancel(long operation);

  /** {@code operation_error}, copied; null if no pull failed. */
  static native ConnectorException operationError(long operation);

  /** {@code operation_close}, on an open handle with no call running on it. */
  static native void operationClose(long operation);
}
