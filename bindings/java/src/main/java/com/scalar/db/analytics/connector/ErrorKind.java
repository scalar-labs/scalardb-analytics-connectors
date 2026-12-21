package com.scalar.db.analytics.connector;

/** The kind of a {@link ConnectorException}, as the connector contract defines it. */
public enum ErrorKind {
  /** Connection or library settings are invalid. */
  INVALID_SETTINGS(1),
  /** The Data Source cannot be reached, or the connection broke. */
  CONNECTION(2),
  /** Authentication failed. */
  AUTHENTICATION(3),
  /** The connector confirmed that the credential lacks the privilege to read a target. */
  PERMISSION_DENIED(4),
  /** The request's shape or range is invalid. */
  INVALID_REQUEST(5),
  /** The call order or session state prevents accepting the request. */
  INVALID_STATE(6),
  /** A stale registration: a referenced table or column no longer exists. */
  DOES_NOT_EXIST(7),
  /** A stale registration: a referenced column's type or nullability changed. */
  SCHEMA_MISMATCH(8),
  /** A referenced table or column is not found, and whether it exists is unknown. */
  NOT_FOUND(9),
  /** A value that cannot be carried exactly was encountered. */
  DATA(10),
  /** The caller cancelled. */
  CANCELLATION(11),
  /** The specified time was exceeded. */
  TIMEOUT(12),
  /** The source or the connector ran out of a resource such as connections or memory. */
  RESOURCE(13),
  /** The Data Source could not run the request for a reason not covered by another kind. */
  DATA_SOURCE(14),
  /** A defect in the connector, including its ADBC driver or the code that reads the source. */
  INTERNAL(15);

  /** The value of the C API's {@code ScalardbAnalyticsConnectorErrorKind}. */
  final int code;

  ErrorKind(int code) {
    this.code = code;
  }

  /** Returns the kind with this C API value. */
  static ErrorKind ofCode(int code) {
    for (ErrorKind kind : values()) {
      if (kind.code == code) {
        return kind;
      }
    }
    throw new IllegalArgumentException("unknown error kind " + code);
  }
}
