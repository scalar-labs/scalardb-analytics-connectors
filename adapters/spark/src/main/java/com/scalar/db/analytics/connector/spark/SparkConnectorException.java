package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.ErrorKind;

/**
 * A request of the Spark adapter to a Data Source that failed, or a table it may not read.
 *
 * <p>The message says what the adapter was doing and, for an error of the connector library, the
 * error's kind as the connector contract names it. The cause is then the library's {@link
 * ConnectorException}, which keeps the kind, whether the request may be retried, and the Data
 * Source's own code and message; that message may contain user data, so it stays out of this
 * exception's message, as it does out of the cause's.
 */
public final class SparkConnectorException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  SparkConnectorException(String message) {
    super(message);
  }

  /** A failure whose cause is not the library's error, such as Arrow's failure to import a batch. */
  SparkConnectorException(String message, Throwable cause) {
    super(message, cause);
  }

  /**
   * Reports an error of the connector library, such as "ScalarDB Analytics could not list the
   * tables of `test`.`public` in catalog cat: data source: the source failed (Data Source code
   * 40001)", as the DuckDB adapter does.
   *
   * @param action what the adapter could not do, such as "list the tables of ..."
   */
  static SparkConnectorException of(String action, ConnectorException error) {
    String message =
        "ScalarDB Analytics could not "
            + action
            + ": "
            + kind(error.kind())
            + ": "
            + error.getMessage();
    return new SparkConnectorException(
        error
            .dataSourceCode()
            .map(code -> message + " (Data Source code " + code + ")")
            .orElse(message),
        error);
  }

  /** Returns an error kind as the connector contract names it. */
  static String kind(ErrorKind kind) {
    switch (kind) {
      case INVALID_SETTINGS:
        return "invalid settings";
      case CONNECTION:
        return "connection";
      case AUTHENTICATION:
        return "authentication";
      case PERMISSION_DENIED:
        return "permission denied";
      case INVALID_REQUEST:
        return "invalid request";
      case INVALID_STATE:
        return "invalid state";
      case DOES_NOT_EXIST:
        return "does not exist";
      case SCHEMA_MISMATCH:
        return "schema mismatch";
      case NOT_FOUND:
        return "not found";
      case DATA:
        return "data";
      case CANCELLATION:
        return "cancellation";
      case TIMEOUT:
        return "timeout";
      case RESOURCE:
        return "resource";
      case DATA_SOURCE:
        return "data source";
      case INTERNAL:
        return "internal";
    }
    throw new IllegalArgumentException("unknown error kind " + kind);
  }
}
