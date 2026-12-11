package com.scalar.db.analytics.connector;

/**
 * The kind of a table, as the source distinguishes it ("Table metadata" in the connector contract).
 * A kind the contract does not name is {@link #OTHER}, with the source's own term beside it.
 */
public enum TableKind {
  TABLE(1),
  VIEW(2),
  EXTERNAL(3),
  /** Another kind, named in the source's own term. */
  OTHER(4);

  /** The value of the C header's constant. */
  final int code;

  TableKind(int code) {
    this.code = code;
  }
}
