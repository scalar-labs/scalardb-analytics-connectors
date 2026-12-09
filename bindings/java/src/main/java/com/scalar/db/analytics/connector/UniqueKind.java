package com.scalar.db.analytics.connector;

/** Whether uniqueness comes from a declared constraint or a unique index. */
public enum UniqueKind {
  CONSTRAINT(1),
  INDEX(2);

  /** The value of the C header's constant. */
  final int code;

  UniqueKind(int code) {
    this.code = code;
  }
}
