package com.scalar.db.analytics.connector;

/** Why a column's Data Source type has no Analytics type ("Unsupported columns" in the contract). */
public enum UnsupportedReason {
  /** The type mapping states that the type is not mapped. */
  NOT_MAPPED(1),
  /** The type mapping defines a mapping that this connector version does not implement. */
  MAPPING_NOT_IMPLEMENTED(2),
  /** A parameter of the type, such as its precision, exceeds the mappable range. */
  PARAMETER_OUT_OF_RANGE(3);

  /** The value of the C header's constant. */
  final int code;

  UnsupportedReason(int code) {
    this.code = code;
  }
}
