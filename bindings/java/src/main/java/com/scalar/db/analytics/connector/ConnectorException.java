package com.scalar.db.analytics.connector;

import java.util.Optional;

/**
 * An error returned by the connector library.
 *
 * <p>{@link #getMessage()} is composed by the library and is safe to log: it never contains
 * credentials or values derived from user data. The Data Source's own code and message are kept
 * apart, because the message may contain user data; they appear in neither {@link #getMessage()}
 * nor {@link #toString()}, and callers keep them out of ordinary logs.
 */
public final class ConnectorException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  private final ErrorKind kind;
  private final boolean retryable;
  private final String dataSourceCode;
  private final String dataSourceMessage;

  /** Created by the library's JNI layer with the C API's error values. */
  ConnectorException(
      int kind,
      boolean retryable,
      String message,
      String dataSourceCode,
      String dataSourceMessage) {
    super(message);
    this.kind = ErrorKind.ofCode(kind);
    this.retryable = retryable;
    this.dataSourceCode = dataSourceCode;
    this.dataSourceMessage = dataSourceMessage;
  }

  /** Returns the kind of the error. */
  public ErrorKind kind() {
    return kind;
  }

  /** Returns whether the same request may succeed when retried. */
  public boolean isRetryable() {
    return retryable;
  }

  /** Returns the error code the Data Source returned, if any. */
  public Optional<String> dataSourceCode() {
    return Optional.ofNullable(dataSourceCode);
  }

  /**
   * Returns the error message the Data Source returned, if any. It may contain user data, so it
   * does not belong in ordinary logs.
   */
  public Optional<String> dataSourceMessage() {
    return Optional.ofNullable(dataSourceMessage);
  }

  @Override
  public String toString() {
    return getClass().getName()
        + " ("
        + kind
        + (retryable ? ", retryable" : "")
        + "): "
        + getMessage();
  }
}
