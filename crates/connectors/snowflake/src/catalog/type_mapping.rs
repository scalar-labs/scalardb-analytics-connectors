//! The Snowflake type mapping
//! (`crates/connectors/snowflake/README.md#type-mapping`).

use analytics_types::{AnalyticsType, DecimalType};
use connector_sdk::UnsupportedReason;

use super::source_metadata::SnowflakeColumn;

/// The `TIME` precisions whose values the driver converts without changing
/// them: those that are a whole Arrow time unit. For the others the driver
/// reads Snowflake's scaled value as the next smaller unit, so `TIME(7)`
/// values would arrive ten times too large.
const TIME_PRECISIONS_READ_EXACTLY: [u8; 4] = [0, 3, 6, 9];

/// Applies the type mapping to one column's `DATA_TYPE` and parameters.
///
/// `NUMBER(p,s)` is `Decimal(p,s)`, including the integer aliases, which
/// Snowflake stores as `NUMBER(38,0)`. Every `TEXT` is `Text`, whatever its
/// length or collation. `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` are instants and
/// `TimestampTz`; `TIMESTAMP_NTZ` is `Timestamp`. Semi-structured,
/// structured, spatial, and vector types, and the rest, are not mapped.
///
/// Every precision of the time types maps, including 7 to 9, although
/// Analytics times and timestamps hold microseconds. This is a decision,
/// agreed with the repository's owner: Snowflake's default precision is 9,
/// so leaving precisions 7 to 9 unsupported would leave most Snowflake time
/// and timestamp columns unreadable. A value with non-zero digits below a
/// microsecond, and a timestamp of precision 7 to 9 outside the range the
/// driver reads in nanoseconds, 1677 to 2262, therefore fail the read
/// (`driver_output`, and the driver option `nanoseconds_error_on_overflow`),
/// since truncating them would lose data without a trace. The first is a
/// `data` error; the second reaches the connector only as text and is a
/// `data-source` error, a known deviation.
///
/// `VARIANT`, `OBJECT`, and `ARRAY` are left unmapped in this version, also
/// as agreed with the owner: the driver returns them as pretty-printed JSON
/// text that is not canonical, and mapping them to `Json` is a change to
/// make together with the other connectors' semi-structured types.
pub(crate) fn map_column(column: &SnowflakeColumn) -> Result<AnalyticsType, UnsupportedReason> {
    Ok(match column.data_type.as_str() {
        "NUMBER" => {
            let (Some(precision), Some(scale)) = (column.numeric_precision, column.numeric_scale)
            else {
                return Err(UnsupportedReason::NotMapped);
            };
            let precision =
                u8::try_from(precision).map_err(|_| UnsupportedReason::ParameterOutOfRange)?;
            let scale = i8::try_from(scale).map_err(|_| UnsupportedReason::ParameterOutOfRange)?;
            AnalyticsType::Decimal(
                DecimalType::new(precision, scale)
                    .map_err(|_| UnsupportedReason::ParameterOutOfRange)?,
            )
        }
        "FLOAT" => AnalyticsType::Double,
        "TEXT" => AnalyticsType::Text,
        "BINARY" => AnalyticsType::Blob,
        "BOOLEAN" => AnalyticsType::Boolean,
        "DATE" => AnalyticsType::Date,
        "TIME" => match column.datetime_precision {
            Some(precision)
                if u8::try_from(precision)
                    .is_ok_and(|precision| TIME_PRECISIONS_READ_EXACTLY.contains(&precision)) =>
            {
                AnalyticsType::Time
            }
            _ => return Err(UnsupportedReason::MappingNotImplemented),
        },
        "TIMESTAMP_NTZ" => AnalyticsType::Timestamp,
        "TIMESTAMP_LTZ" | "TIMESTAMP_TZ" => AnalyticsType::TimestampTz,
        _ => return Err(UnsupportedReason::NotMapped),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(data_type: &str) -> SnowflakeColumn {
        SnowflakeColumn {
            name: "c".to_owned(),
            ordinal_position: 1,
            nullable: true,
            data_type: data_type.to_owned(),
            numeric_precision: None,
            numeric_scale: None,
            datetime_precision: None,
            character_maximum_length: None,
            character_octet_length: None,
            collation_name: None,
            comment: None,
        }
    }

    fn number(precision: i64, scale: i64) -> SnowflakeColumn {
        SnowflakeColumn {
            numeric_precision: Some(precision),
            numeric_scale: Some(scale),
            ..column("NUMBER")
        }
    }

    fn temporal(data_type: &str, precision: i64) -> SnowflakeColumn {
        SnowflakeColumn {
            datetime_precision: Some(precision),
            ..column(data_type)
        }
    }

    fn decimal(precision: u8, scale: i8) -> AnalyticsType {
        AnalyticsType::Decimal(DecimalType::new(precision, scale).unwrap())
    }

    #[test]
    fn scalar_types_map_by_the_table() {
        for (column, expected) in [
            (number(38, 0), decimal(38, 0)),
            (number(18, 4), decimal(18, 4)),
            (number(1, 0), decimal(1, 0)),
            (number(38, 37), decimal(38, 37)),
            (column("FLOAT"), AnalyticsType::Double),
            (
                SnowflakeColumn {
                    character_maximum_length: Some(16_777_216),
                    ..column("TEXT")
                },
                AnalyticsType::Text,
            ),
            (
                SnowflakeColumn {
                    collation_name: Some("en-ci".to_owned()),
                    ..column("TEXT")
                },
                AnalyticsType::Text,
            ),
            (column("BINARY"), AnalyticsType::Blob),
            (column("BOOLEAN"), AnalyticsType::Boolean),
            (column("DATE"), AnalyticsType::Date),
            (temporal("TIME", 9), AnalyticsType::Time),
            (temporal("TIME", 0), AnalyticsType::Time),
            (temporal("TIME", 3), AnalyticsType::Time),
            (temporal("TIME", 6), AnalyticsType::Time),
            (temporal("TIMESTAMP_NTZ", 9), AnalyticsType::Timestamp),
            (temporal("TIMESTAMP_NTZ", 0), AnalyticsType::Timestamp),
            (temporal("TIMESTAMP_NTZ", 7), AnalyticsType::Timestamp),
            (temporal("TIMESTAMP_LTZ", 9), AnalyticsType::TimestampTz),
            (temporal("TIMESTAMP_TZ", 3), AnalyticsType::TimestampTz),
        ] {
            assert_eq!(
                map_column(&column),
                Ok(expected),
                "{}",
                column.data_source_type()
            );
        }
    }

    #[test]
    fn integer_columns_stay_decimals() {
        // INT, BIGINT, and the other aliases are NUMBER(38,0).
        assert_eq!(map_column(&number(38, 0)), Ok(decimal(38, 0)));
        assert_eq!(map_column(&number(9, 0)), Ok(decimal(9, 0)));
    }

    #[test]
    fn time_precisions_the_driver_misreads_are_not_implemented() {
        for precision in [1, 2, 4, 5, 7, 8] {
            assert_eq!(
                map_column(&temporal("TIME", precision)),
                Err(UnsupportedReason::MappingNotImplemented),
                "{precision}"
            );
        }
    }

    #[test]
    fn types_outside_the_mapping_are_not_mapped() {
        for data_type in [
            "VARIANT",
            "OBJECT",
            "ARRAY",
            "MAP",
            "GEOGRAPHY",
            "GEOMETRY",
            "VECTOR",
            "FILE",
            "DECFLOAT",
            "UUID",
        ] {
            assert_eq!(
                map_column(&column(data_type)),
                Err(UnsupportedReason::NotMapped),
                "{data_type}"
            );
        }
    }

    #[test]
    fn numbers_without_or_outside_their_parameters_are_unsupported() {
        assert_eq!(
            map_column(&column("NUMBER")),
            Err(UnsupportedReason::NotMapped)
        );
        assert_eq!(
            map_column(&number(0, 0)),
            Err(UnsupportedReason::ParameterOutOfRange)
        );
        assert_eq!(
            map_column(&number(5, 6)),
            Err(UnsupportedReason::ParameterOutOfRange)
        );
    }
}
