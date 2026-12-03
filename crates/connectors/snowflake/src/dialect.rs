//! Snowflake SQL spelling of identifiers and typed literals.
//!
//! Every literal states its type, so a comparison with a column of the same
//! type compares values of that type, and none depends on a session setting:
//! dates and timestamps are parsed with an explicit format rather than the
//! session's input formats, and a `TIMESTAMP_TZ` literal carries its UTC
//! offset.
//!
//! [`pushdown`](crate::pushdown) admits only literals Snowflake reads as the
//! same value; the spellings of the others are never sent.

use connector_sdk::LiteralValue;
use connector_sql::{
    SqlDialect,
    literal::{MICROS_PER_DAY, civil_from_days, decimal_text, time_text},
};

use crate::SnowflakeConnector;

impl SqlDialect for SnowflakeConnector {
    /// Quotes with double quotes, doubling embedded double quotes. A quoted
    /// identifier keeps its case, since the session sets
    /// `QUOTED_IDENTIFIERS_IGNORE_CASE` to `FALSE`.
    fn quote_identifier(identifier: &str) -> String {
        format!("\"{}\"", identifier.replace('"', "\"\""))
    }

    fn write_literal(literal: &LiteralValue, sql: &mut String) {
        sql.push_str(&literal_sql(literal));
    }
}

/// Quotes a string literal.
///
/// A backslash starts an escape sequence in a Snowflake string literal, so
/// backslashes are doubled as well as quotes.
pub(crate) fn string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

fn literal_sql(literal: &LiteralValue) -> String {
    match literal {
        LiteralValue::Boolean(value) => (if *value { "TRUE" } else { "FALSE" }).to_owned(),
        LiteralValue::Byte(value) => value.to_string(),
        LiteralValue::SmallInt(value) => value.to_string(),
        LiteralValue::Int(value) => value.to_string(),
        LiteralValue::BigInt(value) => value.to_string(),
        LiteralValue::Float(value) => floating(f64::from(*value)),
        LiteralValue::Double(value) => floating(*value),
        // An exact fixed-point literal whose scale is the number of digits
        // after its point.
        LiteralValue::Decimal { value, scale, .. } => decimal_text(*value, *scale),
        LiteralValue::Text(value) => string_literal(value),
        LiteralValue::Blob(value) => {
            let hex: String = value.iter().map(|byte| format!("{byte:02X}")).collect();
            format!("X'{hex}'")
        }
        LiteralValue::Date(days) => {
            format!("TO_DATE('{}', 'YYYY-MM-DD')", date_text(i64::from(*days)))
        }
        LiteralValue::Timestamp(micros) => format!(
            "TO_TIMESTAMP_NTZ('{}', 'YYYY-MM-DD HH24:MI:SS.FF6')",
            timestamp_text(*micros)
        ),
        LiteralValue::TimestampTz(micros) => format!(
            "TO_TIMESTAMP_TZ('{} +00:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')",
            timestamp_text(*micros)
        ),
        LiteralValue::Time(micros) => {
            format!("TO_TIME('{}', 'HH24:MI:SS.FF6')", time_text(*micros))
        }
        LiteralValue::Duration(micros) => string_literal(&format!("{micros} microseconds")),
        LiteralValue::Interval {
            months,
            days,
            nanoseconds,
        } => string_literal(&format!(
            "{months} months {days} days {nanoseconds} nanoseconds"
        )),
        LiteralValue::Null { .. } => "NULL".to_owned(),
        LiteralValue::Logical { carrier, .. } => literal_sql(carrier),
    }
}

/// Spells a `FLOAT` literal: a finite value in exponent notation, which
/// Snowflake reads as `FLOAT`, and NaN and the infinities as the cast of
/// their names.
fn floating(value: f64) -> String {
    if value.is_finite() {
        return format!("{value:e}");
    }
    let name = if value.is_nan() {
        "NaN"
    } else if value > 0.0 {
        "inf"
    } else {
        "-inf"
    };
    format!("'{name}'::FLOAT")
}

/// Formats days from the Unix epoch as `YYYY-MM-DD`.
fn date_text(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Formats microseconds from the Unix epoch as `YYYY-MM-DD HH:MM:SS.ffffff`.
fn timestamp_text(micros: i64) -> String {
    format!(
        "{} {}",
        date_text(micros.div_euclid(MICROS_PER_DAY)),
        time_text(micros.rem_euclid(MICROS_PER_DAY))
    )
}

#[cfg(test)]
mod tests {
    use analytics_types::AnalyticsType;

    use super::*;

    fn literal(value: LiteralValue) -> String {
        let mut sql = String::new();
        SnowflakeConnector::write_literal(&value, &mut sql);
        sql
    }

    #[test]
    fn identifiers_are_quoted_with_doubled_double_quotes() {
        assert_eq!(SnowflakeConnector::quote_identifier("ORDERS"), "\"ORDERS\"");
        assert_eq!(SnowflakeConnector::quote_identifier("a\"b"), "\"a\"\"b\"");
        assert_eq!(SnowflakeConnector::quote_identifier("\"\""), "\"\"\"\"\"\"");
        assert_eq!(
            SnowflakeConnector::quote_identifier("lower case.x"),
            "\"lower case.x\""
        );
    }

    #[test]
    fn strings_double_quotes_and_backslashes() {
        assert_eq!(string_literal("plain"), "'plain'");
        assert_eq!(string_literal("it's"), "'it''s'");
        assert_eq!(string_literal("a\\b"), "'a\\\\b'");
        assert_eq!(string_literal("\\'"), "'\\\\'''");
        assert_eq!(string_literal("\\n"), "'\\\\n'");
        assert_eq!(literal(LiteralValue::Text("ü\n".to_owned())), "'ü\n'");
    }

    #[test]
    fn booleans_and_integers() {
        assert_eq!(literal(LiteralValue::Boolean(true)), "TRUE");
        assert_eq!(literal(LiteralValue::Boolean(false)), "FALSE");
        assert_eq!(literal(LiteralValue::Int(i32::MIN)), "-2147483648");
        assert_eq!(
            literal(LiteralValue::BigInt(i64::MAX)),
            "9223372036854775807"
        );
    }

    #[test]
    fn floating_point_literals_are_exponent_notation_or_special_names() {
        assert_eq!(literal(LiteralValue::Double(0.1)), "1e-1");
        assert_eq!(literal(LiteralValue::Double(1.5)), "1.5e0");
        assert_eq!(literal(LiteralValue::Double(-0.0)), "-0e0");
        assert_eq!(literal(LiteralValue::Double(1e300)), "1e300");
        for value in [f64::MAX, f64::MIN_POSITIVE, f64::from_bits(1), 0.1 + 0.2] {
            let text = literal(LiteralValue::Double(value));
            assert_eq!(text.parse::<f64>().unwrap(), value, "{text}");
        }
        assert_eq!(literal(LiteralValue::Double(f64::NAN)), "'NaN'::FLOAT");
        assert_eq!(literal(LiteralValue::Double(f64::INFINITY)), "'inf'::FLOAT");
        assert_eq!(
            literal(LiteralValue::Double(f64::NEG_INFINITY)),
            "'-inf'::FLOAT"
        );
        assert_eq!(literal(LiteralValue::Float(1.5)), "1.5e0");
    }

    #[test]
    fn decimals_keep_their_scale() {
        for (value, precision, scale, expected) in [
            (1250, 4, 2, "12.50"),
            (-5, 5, 3, "-0.005"),
            (0, 3, 2, "0.00"),
            (7, 1, 0, "7"),
            (
                10_i128.pow(38) - 1,
                38,
                0,
                "99999999999999999999999999999999999999",
            ),
        ] {
            assert_eq!(
                literal(LiteralValue::Decimal {
                    value,
                    precision,
                    scale
                }),
                expected
            );
        }
    }

    #[test]
    fn temporal_literals_do_not_depend_on_session_formats_or_time_zone() {
        assert_eq!(
            literal(LiteralValue::Date(0)),
            "TO_DATE('1970-01-01', 'YYYY-MM-DD')"
        );
        assert_eq!(
            literal(LiteralValue::Date(-719_162)),
            "TO_DATE('0001-01-01', 'YYYY-MM-DD')"
        );
        assert_eq!(
            literal(LiteralValue::Timestamp(-1)),
            "TO_TIMESTAMP_NTZ('1969-12-31 23:59:59.999999', 'YYYY-MM-DD HH24:MI:SS.FF6')"
        );
        assert_eq!(
            literal(LiteralValue::TimestampTz(1_577_836_800_000_001)),
            "TO_TIMESTAMP_TZ('2020-01-01 00:00:00.000001 +00:00', \
             'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')"
        );
        assert_eq!(
            literal(LiteralValue::Time(1)),
            "TO_TIME('00:00:00.000001', 'HH24:MI:SS.FF6')"
        );
    }

    #[test]
    fn binary_and_null_literals() {
        assert_eq!(literal(LiteralValue::Blob(vec![0x00, 0xab])), "X'00AB'");
        assert_eq!(
            literal(LiteralValue::Null {
                data_type: AnalyticsType::Int
            }),
            "NULL"
        );
    }
}
