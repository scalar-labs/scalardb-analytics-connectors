//! The reads, source changes, and failing requests the contract expects of
//! the fixture's objects.
//!
//! The values below are those `setup.sql` writes, in the Arrow types the
//! connector converts the driver's output to.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal32Array, Decimal64Array,
    Decimal128Array, Float64Array, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use connector_sdk::{
    ErrorKind,
    conformance::{
        DriftCase, DriftOutcome, ErrorCase, Expected, ExpectedError, ExpectedPlanning,
        FailingRequest, ReadCase, ReadResult, plan::*,
    },
};
use substrait::proto::{
    Expression, Plan, Type,
    expression::literal::{Decimal, LiteralType, PrecisionTimestamp},
};

use super::SnowflakeFixture;

/// 0001-01-01 and 9999-12-31 in days since 1970-01-01.
const FIRST_DAY: i32 = -719_162;
const LAST_DAY: i32 = 2_932_896;
const MICROS_PER_DAY: i64 = 86_400_000_000;
/// 2020-01-01T00:00:00 in microseconds since 1970-01-01T00:00:00.
const NEW_YEAR_2020: i64 = 18_262 * MICROS_PER_DAY;
/// 1677-09-22T00:00:00 and 2262-04-11T00:00:00.999999, near the ends of the
/// nanosecond range, in microseconds.
const FIRST_NANOSECOND_STAMP: i64 = -9_223_286_400_000_000;
const LAST_NANOSECOND_STAMP: i64 = 9_223_286_400_999_999;

pub fn read_cases(fixture: &SnowflakeFixture) -> Vec<ReadCase> {
    let mut cases = vec![ReadCase {
        name: "every mapping rule reads its boundary values and NULL",
        offered: value_types(fixture),
        expected: remote(ReadResult::Rows(value_type_rows())),
    }];
    cases.extend(uncarried_cases(fixture));
    cases.extend(filter_cases(fixture));
    cases
}

/// Values the Analytics types cannot carry exactly fail the read as `data`,
/// except a timestamp outside the nanosecond range, which the driver rejects
/// in the result stream: a known deviation.
fn uncarried_cases(fixture: &SnowflakeFixture) -> Vec<ReadCase> {
    let case = |name, table: &str, column: Type| ReadCase {
        name,
        offered: ReadPlan::new(
            fixture.table(table).each_ref().map(String::as_str),
            vec![("ID", decimal(38, 0, false)), (column_name(table), column)],
        )
        .build(),
        expected: remote(ReadResult::Error(ExpectedError {
            kind: ErrorKind::Data,
            retryable: false,
        })),
    };
    vec![
        case(
            "a timestamp with digits below a microsecond is a data error",
            "FINE_TIMESTAMPS",
            timestamp(true),
        ),
        case(
            "a time with digits below a microsecond is a data error",
            "FINE_TIMES",
            time(true),
        ),
        ReadCase {
            expected: ExpectedPlanning::Planned {
                local_work: false,
                result: Expected::KnownDeviation {
                    contract: ReadResult::Error(ExpectedError {
                        kind: ErrorKind::Data,
                        retryable: false,
                    }),
                    observed: ReadResult::Error(ExpectedError {
                        kind: ErrorKind::DataSource,
                        retryable: false,
                    }),
                    reason: "the driver rejects the value while it converts a batch of the \
                             result stream, so its error reaches the connector only as text",
                },
            },
            ..case(
                "a nanosecond timestamp outside 1677 to 2262 is a data error",
                "ANCIENT_TIMESTAMPS",
                timestamp(true),
            )
        },
    ]
}

/// The second column of a table of [`uncarried_cases`].
fn column_name(table: &str) -> &'static str {
    if table == "FINE_TIMES" {
        "MOMENT"
    } else {
        "STAMP"
    }
}

/// A filter that runs remotely returns only its rows; one that stays local
/// leaves the whole table to the remote result.
fn filter_cases(fixture: &SnowflakeFixture) -> Vec<ReadCase> {
    let remote_ids = |ids: Vec<i128>| {
        remote(ReadResult::Rows(vec![Arc::new(
            Decimal128Array::from(ids)
                .with_precision_and_scale(38, 0)
                .unwrap(),
        )]))
    };
    let local = || ExpectedPlanning::Planned {
        local_work: true,
        result: Expected::Contract(ReadResult::Rows(filtering_rows())),
    };
    let case = |name, filter, expected| ReadCase {
        name,
        offered: filtering(fixture, filter),
        expected,
    };
    let new_year = |precision_timestamp: fn(PrecisionTimestamp) -> LiteralType| {
        literal(precision_timestamp(PrecisionTimestamp {
            precision: 6,
            value: NEW_YEAR_2020,
        }))
    };
    vec![
        case(
            "decimal comparison of an integer column runs remotely",
            call("gt", vec![column(0), number(1, 38, 0)]),
            remote_ids(vec![2, 3]),
        ),
        case(
            "text equality without a collation runs remotely",
            call("equal", vec![column(1), string("a")]),
            remote_ids(vec![1]),
        ),
        case(
            "text ordering without a collation runs remotely",
            call("lt", vec![column(1), string("a!")]),
            remote_ids(vec![1, 3]),
        ),
        case(
            "text equality between columns without a collation runs remotely",
            call("equal", vec![column(1), column(10)]),
            remote_ids(vec![1, 3]),
        ),
        case(
            "an en-ci collation folds case",
            call("equal", vec![column(2), string("a")]),
            local(),
        ),
        case(
            "an rtrim collation ignores trailing spaces",
            call("equal", vec![column(12), string("a")]),
            local(),
        ),
        case(
            "CHAR values are not padded and compare as stored",
            call("equal", vec![column(3), string("a")]),
            remote_ids(vec![1]),
        ),
        case(
            "floating-point comparison runs remotely",
            call("gt", vec![column(4), literal(LiteralType::Fp64(1.0))]),
            remote_ids(vec![2, 3]),
        ),
        ReadCase {
            name: "NaN equals itself and orders above infinity at Snowflake too",
            offered: ReadPlan::new(
                fixture.table("SCORES").each_ref().map(String::as_str),
                vec![("ID", decimal(38, 0, false)), ("SCORE", fp64(true))],
            )
            .filter(call(
                "gte",
                vec![column(1), literal(LiteralType::Fp64(f64::INFINITY))],
            ))
            .project(vec![(0, "ID")])
            .build(),
            expected: remote_ids(vec![2, 3]),
        },
        ReadCase {
            name: "a NaN literal matches NaN values",
            offered: ReadPlan::new(
                fixture.table("SCORES").each_ref().map(String::as_str),
                vec![("ID", decimal(38, 0, false)), ("SCORE", fp64(true))],
            )
            .filter(call(
                "equal",
                vec![column(1), literal(LiteralType::Fp64(f64::NAN))],
            ))
            .project(vec![(0, "ID")])
            .build(),
            expected: remote_ids(vec![2]),
        },
        case(
            "date comparison runs remotely",
            call("gt", vec![column(5), literal(LiteralType::Date(18_414))]),
            remote_ids(vec![3]),
        ),
        case(
            "decimal comparison runs remotely",
            call("lt", vec![column(6), number(0, 5, 2)]),
            remote_ids(vec![2]),
        ),
        case(
            "TIMESTAMP_TZ instants compare in UTC whatever offset they were written with",
            call(
                "equal",
                vec![column(7), new_year(LiteralType::PrecisionTimestampTz)],
            ),
            remote_ids(vec![1, 2]),
        ),
        case(
            "TIMESTAMP_LTZ instants compare in UTC",
            call(
                "equal",
                vec![column(11), new_year(LiteralType::PrecisionTimestampTz)],
            ),
            remote_ids(vec![1, 2]),
        ),
        case(
            "timestamp comparison runs remotely",
            call(
                "gt",
                vec![column(8), new_year(LiteralType::PrecisionTimestamp)],
            ),
            remote_ids(vec![2]),
        ),
        case(
            "Boolean comparison runs remotely",
            call(
                "equal",
                vec![column(9), literal(LiteralType::Boolean(true))],
            ),
            remote_ids(vec![1, 3]),
        ),
        case(
            "Boolean composition and null tests run remotely",
            call(
                "or",
                vec![
                    call("is_null", vec![column(5)]),
                    call(
                        "not",
                        vec![call("equal", vec![column(0), number(1, 38, 0)])],
                    ),
                ],
            ),
            remote_ids(vec![2, 3]),
        ),
        case(
            "a non-normalized tree runs remotely",
            call(
                "and",
                vec![
                    call(
                        "not",
                        vec![call(
                            "not",
                            vec![call("gt", vec![column(0), number(1, 38, 0)])],
                        )],
                    ),
                    call(
                        "and",
                        vec![
                            call("lte", vec![column(0), number(2, 38, 0)]),
                            call("is_not_null", vec![column(0)]),
                        ],
                    ),
                ],
            ),
            remote_ids(vec![2]),
        ),
    ]
}

pub fn drift_cases<'a>(fixture: &'a SnowflakeFixture) -> Vec<DriftCase<'a>> {
    let plan = |table: &str, amount_nullable: Option<bool>| {
        let mut columns = vec![("ID", decimal(38, 0, false))];
        columns.extend(amount_nullable.map(|nullable| ("AMOUNT", decimal(38, 0, nullable))));
        ReadPlan::new(fixture.table(table).each_ref().map(String::as_str), columns).build()
    };
    let change = |sql: &'static str| -> Box<dyn Fn() + 'a> { Box::new(move || fixture.sql(sql)) };
    vec![
        DriftCase {
            name: "a changed column type",
            offered: plan("RETYPED", Some(false)),
            change: change(
                "CREATE OR REPLACE TABLE ${schema}.RETYPED \
                 (ID NUMBER(38,0) NOT NULL, AMOUNT NUMBER(10,2) NOT NULL)",
            ),
            expected: DriftOutcome::Fails(ErrorKind::SchemaMismatch),
        },
        DriftCase {
            name: "a dropped column",
            offered: plan("NARROWED", Some(false)),
            change: change("ALTER TABLE ${schema}.NARROWED DROP COLUMN AMOUNT"),
            expected: DriftOutcome::Fails(ErrorKind::DoesNotExist),
        },
        DriftCase {
            name: "a dropped table, which Snowflake cannot tell from a hidden one",
            offered: plan("REMOVED", None),
            change: change("DROP TABLE ${schema}.REMOVED"),
            expected: DriftOutcome::Fails(ErrorKind::NotFound),
        },
        DriftCase {
            name: "a NOT NULL column made nullable",
            offered: plan("RELAXED", Some(false)),
            change: change("ALTER TABLE ${schema}.RELAXED ALTER COLUMN AMOUNT DROP NOT NULL"),
            expected: DriftOutcome::Fails(ErrorKind::SchemaMismatch),
        },
        DriftCase {
            name: "a nullable column made NOT NULL",
            offered: plan("TIGHTENED", Some(true)),
            change: change("ALTER TABLE ${schema}.TIGHTENED ALTER COLUMN AMOUNT SET NOT NULL"),
            expected: DriftOutcome::Reads,
        },
    ]
}

/// The failures one credential can show: a rejected password, a warehouse
/// that does not exist, and a table that is not found. Permission denied
/// needs a second role, which the fixture does not have.
pub fn error_cases(fixture: &SnowflakeFixture) -> Vec<ErrorCase> {
    let failing = |kind| {
        Expected::Contract(ExpectedError {
            kind,
            retryable: false,
        })
    };
    vec![
        ErrorCase {
            name: "a rejected password",
            options: fixture.rejected_options(),
            request: FailingRequest::OpenSession,
            expected: failing(ErrorKind::Authentication),
        },
        ErrorCase {
            name: "a warehouse that does not exist",
            options: fixture.missing_warehouse_options(),
            request: FailingRequest::OpenSession,
            expected: failing(ErrorKind::InvalidSettings),
        },
        ErrorCase {
            name: "reading a table that is not found",
            options: fixture.credential_options(),
            request: FailingRequest::Read(Box::new(
                ReadPlan::new(
                    fixture.table("MISSING").each_ref().map(String::as_str),
                    vec![("ID", decimal(38, 0, false)), ("LABEL", text(true))],
                )
                .filter(call(
                    "equal",
                    vec![column(1), string("conformance-literal")],
                ))
                .build(),
            )),
            expected: failing(ErrorKind::NotFound),
        },
    ]
}

fn remote(result: ReadResult) -> ExpectedPlanning {
    ExpectedPlanning::Planned {
        local_work: false,
        result: Expected::Contract(result),
    }
}

/// A decimal literal of `value` unscaled, with `precision` and `scale`.
fn number(value: i128, precision: i32, scale: i32) -> Expression {
    literal(LiteralType::Decimal(Decimal {
        value: value.to_le_bytes().to_vec(),
        precision,
        scale,
    }))
}

fn string(value: &str) -> Expression {
    literal(LiteralType::String(value.to_owned()))
}

/// Every mapped column of `VALUE_TYPES` but the collated string, which the
/// filters cover.
fn value_types(fixture: &SnowflakeFixture) -> Plan {
    ReadPlan::new(
        fixture.table("VALUE_TYPES").each_ref().map(String::as_str),
        vec![
            ("ID", decimal(38, 0, false)),
            ("BIG", decimal(38, 0, true)),
            ("NARROW", decimal(5, 2, true)),
            ("MEDIUM", decimal(18, 4, true)),
            ("WIDEST", decimal(38, 4, true)),
            ("RATIO", fp64(true)),
            ("LABEL", text(true)),
            ("BOUNDED", text(true)),
            ("FIXED", text(true)),
            ("BYTES", binary(true)),
            ("DAY", date(true)),
            ("MOMENT", time(true)),
            ("WHOLE_SECONDS", time(true)),
            ("STAMP", timestamp(true)),
            ("STAMP_MILLIS", timestamp(true)),
            ("LOCAL_INSTANT", timestamp_tz(true)),
            ("OFFSET_INSTANT", timestamp_tz(true)),
            ("FLAG", boolean(true)),
        ],
    )
    .build()
}

/// The three rows of `VALUE_TYPES`: minima of the dates and times and
/// maxima of the numbers, NULL, and the opposite.
fn value_type_rows() -> Vec<ArrayRef> {
    let text =
        |values: [Option<&str>; 3]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };
    let nines = |digits: u32| 10_i128.pow(digits) - 1;
    let decimal128 = |values: Vec<Option<i128>>, scale: i8| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(38, scale)
                .unwrap(),
        )
    };
    let micros = |values: [Option<i64>; 3]| TimestampMicrosecondArray::from(values.to_vec());
    let last_day = i64::from(LAST_DAY) * MICROS_PER_DAY;
    let first_day = i64::from(FIRST_DAY) * MICROS_PER_DAY;
    vec![
        decimal128(vec![Some(1), Some(2), Some(3)], 0),
        decimal128(vec![Some(nines(38)), None, Some(-nines(38))], 0),
        Arc::new(
            Decimal32Array::from(vec![Some(99_999), None, Some(-99_999)])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ),
        Arc::new(
            Decimal64Array::from(vec![
                Some(999_999_999_999_999_999),
                None,
                Some(-999_999_999_999_999_999),
            ])
            .with_precision_and_scale(18, 4)
            .unwrap(),
        ),
        decimal128(vec![Some(nines(38)), None, Some(-nines(38))], 4),
        Arc::new(Float64Array::from(vec![Some(0.25), None, Some(f64::MAX)])),
        text([Some("héllo"), None, Some("日本語")]),
        text([Some("ten chars."), None, Some("")]),
        // CHAR(n) values are not padded.
        text([Some("ab"), None, Some("abcde")]),
        Arc::new(BinaryArray::from(vec![
            Some([0x00, 0xff, 0x00].as_slice()),
            None,
            Some([].as_slice()),
        ])),
        Arc::new(Date32Array::from(vec![
            Some(FIRST_DAY),
            None,
            Some(LAST_DAY),
        ])),
        Arc::new(Time64MicrosecondArray::from(vec![
            Some(0),
            None,
            Some(MICROS_PER_DAY - 1),
        ])),
        Arc::new(Time64MicrosecondArray::from(vec![
            Some(0),
            None,
            Some(MICROS_PER_DAY - 1_000_000),
        ])),
        Arc::new(micros([
            Some(FIRST_NANOSECOND_STAMP),
            None,
            Some(LAST_NANOSECOND_STAMP),
        ])),
        Arc::new(micros([
            Some(first_day),
            None,
            Some(last_day + MICROS_PER_DAY - 1_000),
        ])),
        // 2262-04-11T00:00:00.999999+09:00 is nine hours earlier in UTC.
        Arc::new(
            micros([
                Some(FIRST_NANOSECOND_STAMP),
                None,
                Some(LAST_NANOSECOND_STAMP - 9 * 3_600_000_000),
            ])
            .with_timezone("UTC"),
        ),
        // 9999-12-31T23:59:59.999999+08:00 is eight hours earlier in UTC.
        Arc::new(
            micros([
                Some(first_day),
                None,
                Some(last_day + MICROS_PER_DAY - 1 - 8 * 3_600_000_000),
            ])
            .with_timezone("UTC"),
        ),
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
    ]
}

fn filtering(fixture: &SnowflakeFixture, filter: Expression) -> Plan {
    ReadPlan::new(
        fixture.table("FILTERING").each_ref().map(String::as_str),
        vec![
            ("ID", decimal(38, 0, false)),
            ("LABEL", text(true)),
            ("FOLDED", text(true)),
            ("CODE", text(true)),
            ("SCORE", fp64(true)),
            ("DAY", date(true)),
            ("AMOUNT", decimal(5, 2, true)),
            ("INSTANT", timestamp_tz(true)),
            ("STAMP", timestamp(true)),
            ("FLAG", boolean(true)),
            ("OTHER_LABEL", text(true)),
            ("LOCAL_INSTANT", timestamp_tz(true)),
            ("TRIMMED", text(true)),
        ],
    )
    .filter(filter)
    .project(vec![(0, "ID")])
    .build()
}

/// Every row of `FILTERING`, as a remote result that leaves the filter
/// local.
fn filtering_rows() -> Vec<ArrayRef> {
    let text = |values: [&str; 3]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };
    let new_year_2021 = 18_628 * MICROS_PER_DAY;
    let instants = || -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from(vec![NEW_YEAR_2020, NEW_YEAR_2020, new_year_2021])
                .with_timezone("UTC"),
        )
    };
    vec![
        Arc::new(
            Decimal128Array::from(vec![1, 2, 3])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        ),
        text(["a", "b", "a "]),
        text(["A", "b", "a"]),
        text(["a", "b", "a "]),
        Arc::new(Float64Array::from(vec![0.5, 2.5, 1.5])),
        Arc::new(Date32Array::from(vec![Some(18_262), None, Some(18_628)])),
        Arc::new(
            Decimal32Array::from(vec![Some(150), Some(-100), None])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ),
        instants(),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(NEW_YEAR_2020),
            Some(18_414 * MICROS_PER_DAY),
            None,
        ])),
        Arc::new(BooleanArray::from(vec![true, false, true])),
        text(["a", "c", "a "]),
        instants(),
        text(["a", "b", "a "]),
    ]
}
