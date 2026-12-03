//! Converting the ADBC Snowflake driver's output to Analytics values.
//!
//! The driver converts Snowflake's Arrow result encodings, scaled integers
//! and timestamp structs, to standard Arrow types. `FLOAT`, `TEXT`,
//! `BINARY`, `BOOLEAN`, and `DATE` arrive in their Analytics storage type and
//! pass through. The rest are converted without changing any value:
//!
//! | Mapping rule | Driver output | Conversion |
//! | --- | --- | --- |
//! | `NUMBER(p,s)` | `Decimal128(p,s)` | To the narrowest Arrow decimal of precision p; a value with more than p digits is a `data` error |
//! | `TIME(p)` | `Time32` in seconds (p 0) or milliseconds (p 3), `Time64` in microseconds (p 6) or nanoseconds (p 9) | To microseconds; a value with a fraction of a microsecond is a `data` error |
//! | `TIMESTAMP_NTZ(p)` | `Timestamp` without a time zone, in the smallest unit that holds p digits | To microseconds; a value with a fraction of a microsecond is a `data` error |
//! | `TIMESTAMP_LTZ(p)` | `Timestamp` with the session's time zone, UTC | As `TIMESTAMP_NTZ`, labelled `UTC`; the instant is unchanged |
//! | `TIMESTAMP_TZ(p)` | `Timestamp` with time zone `UTC`, the instant of each value | As `TIMESTAMP_LTZ` |
//!
//! These are the types the driver's source (`record_reader.go`, go/v1.16.0)
//! builds for each Snowflake type; they are not yet checked against an
//! account. A column in any other form fails the read as `internal`, naming
//! the type that arrived.

use std::sync::Arc;

use analytics_types::{
    AnalyticsType, DecimalType as AnalyticsDecimal,
    arrow_schema::{DataType, TimeUnit},
};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, PrimitiveArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray,
    types::{Decimal32Type, Decimal64Type, Decimal128Type, DecimalType},
};
use connector_sdk::{
    ConnectorError, ErrorKind,
    convert::{downcast, not_carried, timestamps_to_micros},
};

/// Converts one column of the driver's output to `target`'s Analytics storage.
pub(crate) fn convert_column(
    column: &ArrayRef,
    target: &AnalyticsType,
) -> Result<ArrayRef, ConnectorError> {
    if column.data_type() == &target.storage_type() {
        return Ok(Arc::clone(column));
    }
    match (column.data_type(), target) {
        (DataType::Decimal128(_, scale), AnalyticsType::Decimal(decimal))
            if *scale == decimal.scale() =>
        {
            decimals(downcast::<Decimal128Array>(column)?, *decimal)
        }
        (DataType::Time32(_) | DataType::Time64(_), AnalyticsType::Time) => times(column),
        (DataType::Timestamp(_, Some(_)), AnalyticsType::TimestampTz) => {
            Ok(Arc::new(timestamps_to_micros(column)?.with_timezone("UTC")))
        }
        (DataType::Timestamp(_, None), AnalyticsType::Timestamp) => {
            Ok(Arc::new(timestamps_to_micros(column)?))
        }
        _ => Err(unexpected(column, target)),
    }
}

/// Narrows `Decimal128` values of `decimal`'s scale to `decimal`'s storage,
/// checking that each has at most its precision of digits.
fn decimals(
    values: &Decimal128Array,
    decimal: AnalyticsDecimal,
) -> Result<ArrayRef, ConnectorError> {
    let precision = decimal.precision();
    let limit = 10_i128.pow(u32::from(precision));
    let target = || format!("Decimal({precision}, {})", decimal.scale());
    let checked = values
        .iter()
        .map(|value| {
            value
                .map(|value| {
                    (value.unsigned_abs() < limit.unsigned_abs())
                        .then_some(value)
                        .ok_or_else(|| not_carried(&target()))
                })
                .transpose()
        })
        .collect::<Result<Vec<_>, _>>()?;
    match AnalyticsType::Decimal(decimal).storage_type() {
        DataType::Decimal32(..) => narrowed::<Decimal32Type>(&checked, decimal),
        DataType::Decimal64(..) => narrowed::<Decimal64Type>(&checked, decimal),
        _ => narrowed::<Decimal128Type>(&checked, decimal),
    }
}

/// Builds a decimal array of width `T` from unscaled values that already fit
/// `decimal`'s precision.
fn narrowed<T: DecimalType>(
    values: &[Option<i128>],
    decimal: AnalyticsDecimal,
) -> Result<ArrayRef, ConnectorError>
where
    T::Native: TryFrom<i128>,
{
    let internal = || {
        ConnectorError::new(
            ErrorKind::Internal,
            false,
            "a decimal within its precision did not fit its storage",
        )
    };
    let array = values
        .iter()
        .map(|value| {
            value
                .map(|value| T::Native::try_from(value).map_err(|_| internal()))
                .transpose()
        })
        .collect::<Result<PrimitiveArray<T>, _>>()?
        .with_precision_and_scale(decimal.precision(), decimal.scale())
        .map_err(|_| internal())?;
    Ok(Arc::new(array))
}

/// Aligns times of day of any unit to microseconds. Seconds and
/// milliseconds are multiplied; nanoseconds must be whole microseconds, or
/// the value is a `data` error.
fn times(column: &ArrayRef) -> Result<ArrayRef, ConnectorError> {
    let micros: Time64MicrosecondArray = match column.data_type() {
        DataType::Time64(TimeUnit::Microsecond) => return Ok(Arc::clone(column)),
        DataType::Time32(TimeUnit::Second) => downcast::<Time32SecondArray>(column)?
            .iter()
            .map(|value| value.map(|seconds| i64::from(seconds) * 1_000_000))
            .collect(),
        DataType::Time32(TimeUnit::Millisecond) => downcast::<Time32MillisecondArray>(column)?
            .iter()
            .map(|value| value.map(|millis| i64::from(millis) * 1_000))
            .collect(),
        DataType::Time64(TimeUnit::Nanosecond) => downcast::<Time64NanosecondArray>(column)?
            .iter()
            .map(|value| {
                value
                    .map(|nanos| {
                        (nanos % 1_000 == 0)
                            .then_some(nanos / 1_000)
                            .ok_or_else(|| not_carried("a microsecond time of day"))
                    })
                    .transpose()
            })
            .collect::<Result<_, _>>()?,
        _ => return Err(unexpected(column, &AnalyticsType::Time)),
    };
    Ok(Arc::new(micros))
}

/// The error for a column that arrived in a form the connector does not
/// convert to `target`, naming both types and no value.
fn unexpected(column: &ArrayRef, target: &AnalyticsType) -> ConnectorError {
    ConnectorError::new(
        ErrorKind::Internal,
        false,
        format!(
            "the Snowflake driver returned a {} column where {} storage was expected",
            column.data_type(),
            target.storage_type()
        ),
    )
}

#[cfg(test)]
mod tests {
    use analytics_types::arrow_schema::{Field, Schema};
    use arrow_array::{
        BooleanArray, Date32Array, Decimal32Array, Decimal64Array, Float64Array, RecordBatch,
        StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };

    use super::*;

    fn decimal(precision: u8, scale: i8) -> AnalyticsType {
        AnalyticsType::Decimal(AnalyticsDecimal::new(precision, scale).unwrap())
    }

    fn decimal128(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    }

    #[test]
    fn storage_types_pass_through() {
        for (column, target) in [
            (
                Arc::new(Float64Array::from(vec![Some(f64::NAN), None])) as ArrayRef,
                AnalyticsType::Double,
            ),
            (
                Arc::new(StringArray::from(vec![Some("a  "), None])),
                AnalyticsType::Text,
            ),
            (
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                AnalyticsType::Boolean,
            ),
            (
                Arc::new(Date32Array::from(vec![Some(-719_162), None])),
                AnalyticsType::Date,
            ),
            (
                Arc::new(Time64MicrosecondArray::from(vec![Some(1), None])),
                AnalyticsType::Time,
            ),
            (decimal128(vec![Some(-1)], 38, 0), decimal(38, 0)),
        ] {
            let converted = convert_column(&column, &target).unwrap();
            assert!(Arc::ptr_eq(&column, &converted), "{target:?}");
        }
    }

    #[test]
    fn decimals_of_up_to_eighteen_digits_narrow_to_their_storage() {
        let narrow =
            convert_column(&decimal128(vec![Some(99_999), None], 5, 2), &decimal(5, 2)).unwrap();
        assert_eq!(
            narrow.as_ref(),
            &Decimal32Array::from(vec![Some(99_999), None])
                .with_precision_and_scale(5, 2)
                .unwrap()
        );
        let max18 = 999_999_999_999_999_999_i128;
        let medium =
            convert_column(&decimal128(vec![Some(-max18)], 18, 4), &decimal(18, 4)).unwrap();
        assert_eq!(
            medium.as_ref(),
            &Decimal64Array::from(vec![-999_999_999_999_999_999_i64])
                .with_precision_and_scale(18, 4)
                .unwrap()
        );
    }

    #[test]
    fn integer_columns_stay_decimals_without_narrowing_to_integers() {
        // NUMBER(38,0), the type of INT columns, keeps Decimal128(38, 0).
        let column = decimal128(vec![Some(i128::from(i64::MAX) + 1)], 38, 0);
        let converted = convert_column(&column, &decimal(38, 0)).unwrap();
        assert_eq!(converted.data_type(), &DataType::Decimal128(38, 0));
    }

    #[test]
    fn a_decimal_wider_than_its_column_is_checked_against_the_mapped_precision() {
        let wider = convert_column(&decimal128(vec![Some(12_345)], 38, 2), &decimal(5, 2)).unwrap();
        assert_eq!(wider.data_type(), &DataType::Decimal32(5, 2));
        let error =
            convert_column(&decimal128(vec![Some(100_000)], 38, 2), &decimal(5, 2)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Data);
        assert!(!error.safe_message().contains("100000"));
    }

    #[test]
    fn a_decimal_of_another_scale_is_internal() {
        let error = convert_column(&decimal128(vec![Some(1)], 5, 3), &decimal(5, 2)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.safe_message().contains("Decimal128(5, 3)"), "{error}");
    }

    #[test]
    fn times_of_every_unit_align_to_microseconds() {
        let expected = Time64MicrosecondArray::from(vec![Some(3_600_000_000), None]);
        for column in [
            Arc::new(Time32SecondArray::from(vec![Some(3_600), None])) as ArrayRef,
            Arc::new(Time32MillisecondArray::from(vec![Some(3_600_000), None])),
            Arc::new(Time64NanosecondArray::from(vec![
                Some(3_600_000_000_000),
                None,
            ])),
        ] {
            let converted = convert_column(&column, &AnalyticsType::Time).unwrap();
            assert_eq!(converted.as_ref(), &expected, "{}", column.data_type());
        }
        // TIME(9), Snowflake's default, at the last microsecond of the day.
        let last: ArrayRef = Arc::new(Time64NanosecondArray::from(vec![86_399_999_999_000]));
        assert_eq!(
            convert_column(&last, &AnalyticsType::Time)
                .unwrap()
                .as_ref(),
            &Time64MicrosecondArray::from(vec![86_399_999_999])
        );
    }

    #[test]
    fn a_time_with_a_fraction_of_a_microsecond_is_a_data_error() {
        let column: ArrayRef =
            Arc::new(Time64NanosecondArray::from(vec![Some(1_000), Some(1_001)]));
        let error = convert_column(&column, &AnalyticsType::Time).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Data);
        assert!(!error.safe_message().contains("1001"), "{error}");
    }

    #[test]
    fn naive_timestamps_of_every_unit_align_to_microseconds() {
        let expected = TimestampMicrosecondArray::from(vec![Some(-2_000_000), None]);
        for column in [
            Arc::new(TimestampSecondArray::from(vec![Some(-2), None])) as ArrayRef,
            Arc::new(TimestampMillisecondArray::from(vec![Some(-2_000), None])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-2_000_000),
                None,
            ])),
            Arc::new(TimestampNanosecondArray::from(vec![
                Some(-2_000_000_000),
                None,
            ])),
        ] {
            let converted = convert_column(&column, &AnalyticsType::Timestamp).unwrap();
            assert_eq!(converted.as_ref(), &expected, "{}", column.data_type());
        }
    }

    #[test]
    fn a_timestamp_with_a_fraction_of_a_microsecond_is_a_data_error() {
        // TIMESTAMP_NTZ(9), Snowflake's default, holding nanoseconds.
        let column: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1_000, 1_500]));
        let error = convert_column(&column, &AnalyticsType::Timestamp).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Data);
        let zoned: ArrayRef =
            Arc::new(TimestampNanosecondArray::from(vec![999]).with_timezone("UTC"));
        let error = convert_column(&zoned, &AnalyticsType::TimestampTz).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Data);
    }

    #[test]
    fn local_and_offset_timestamps_are_instants_labelled_utc() {
        // TIMESTAMP_LTZ arrives with the session zone, which the fixed
        // session settings make UTC; TIMESTAMP_TZ arrives as UTC instants.
        for zone in ["UTC", "Etc/UTC", "America/Los_Angeles", "+09:00"] {
            let column: ArrayRef = Arc::new(
                TimestampNanosecondArray::from(vec![Some(5_000), None]).with_timezone(zone),
            );
            let converted = convert_column(&column, &AnalyticsType::TimestampTz).unwrap();
            assert_eq!(
                converted.as_ref(),
                &TimestampMicrosecondArray::from(vec![Some(5), None]).with_timezone("UTC")
            );
        }
        let millis: ArrayRef =
            Arc::new(TimestampMillisecondArray::from(vec![7]).with_timezone("UTC"));
        assert_eq!(
            convert_column(&millis, &AnalyticsType::TimestampTz)
                .unwrap()
                .as_ref(),
            &TimestampMicrosecondArray::from(vec![7_000]).with_timezone("UTC")
        );
    }

    #[test]
    fn timestamps_with_and_without_a_zone_are_not_mixed() {
        let naive: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![1]));
        let error = convert_column(&naive, &AnalyticsType::TimestampTz).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        let zoned: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![1]).with_timezone("UTC"));
        let error = convert_column(&zoned, &AnalyticsType::Timestamp).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }

    #[test]
    fn other_forms_are_internal_and_name_the_arrived_type() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["1.5"]));
        let error = convert_column(&text, &decimal(5, 2)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.safe_message().contains("Utf8"), "{error}");
        assert!(!error.safe_message().contains("1.5"), "{error}");
        let integers: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1]));
        let error = convert_column(&integers, &AnalyticsType::Time).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
    }

    #[test]
    fn a_batch_converts_column_by_column() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ID", DataType::Decimal128(38, 0), true),
                Field::new("AT", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            ])),
            vec![
                decimal128(vec![Some(1)], 38, 0),
                Arc::new(TimestampNanosecondArray::from(vec![Some(1_000)])),
            ],
        )
        .unwrap();
        let targets = [decimal(9, 0), AnalyticsType::Timestamp];
        let converted: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .zip(&targets)
            .map(|(column, target)| convert_column(column, target).unwrap())
            .collect();
        assert_eq!(converted[0].data_type(), &DataType::Decimal32(9, 0));
        assert_eq!(
            converted[1].data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }
}
