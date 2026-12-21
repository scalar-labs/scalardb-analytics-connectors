//! Pushdown planning for Snowflake: the read table's current facts, and
//! which offered filters Snowflake evaluates with the same meaning.

use analytics_types::AnalyticsType;
use connector_sdk::{
    BinaryOperator, Catalog, Connector, ConnectorError, ErrorKind, ExecutionOutput, LiteralValue,
    LogicalExpression, LogicalExpressionKind, LogicalPlan, PlanningError, Session, TableRecord,
    TableReference,
};

use connector_sql::literal::MICROS_PER_DAY;

use crate::{SnowflakeConnector, catalog::SnowflakeColumn};

/// Facts about the read table, loaded from `INFORMATION_SCHEMA` for one
/// planning call.
pub struct PlanningFacts {
    /// Whether the column at each base-schema position is a table's `TEXT`
    /// column without a collation, whose values Snowflake compares as their
    /// UTF-8 bytes.
    byte_ordered_text: Vec<bool>,
}

/// The first and last day the connector sends date and timestamp literals
/// for, in days since 1970-01-01: 0001-01-01 through 9999-12-31, the years a
/// literal spells with four digits.
const LITERAL_DAYS: std::ops::RangeInclusive<i32> = -719_162..=2_932_896;

/// Resolves the binding to a table and reads its current columns.
///
/// The binding is the table's database, schema, and name. A table
/// `INFORMATION_SCHEMA` does not show is `not found`, since it may be
/// hidden; Snowflake shows every column of a table it shows, so a base column
/// that is gone no longer exists.
pub(crate) fn planning_facts(
    session: &Session<SnowflakeConnector>,
    offered_plan: &LogicalPlan,
) -> Result<(TableReference, PlanningFacts), PlanningError> {
    let invalid_binding = || {
        PlanningError::Connector(ConnectorError::new(
            ErrorKind::InvalidRequest,
            false,
            "a Snowflake table binding is a database, a schema, and a table name",
        ))
    };
    let (binding, base_schema) = offered_plan.table_read().ok_or_else(invalid_binding)?;
    let [database, schema, name] = binding.components() else {
        return Err(invalid_binding());
    };
    let table = TableReference::new(vec![database.clone(), schema.clone(), name.clone()])
        .map_err(|_| invalid_binding())?;
    let records = <SnowflakeConnector as Connector>::Catalog::table_metadata(
        session,
        std::slice::from_ref(&table),
    )
    .and_then(ExecutionOutput::read_to_end)
    .map_err(PlanningError::Connector)?;
    let metadata = match records.into_iter().next() {
        Some(TableRecord::Read { metadata, .. }) => metadata,
        Some(TableRecord::PermissionDenied { .. }) => {
            return Err(PlanningError::Connector(ConnectorError::new(
                ErrorKind::PermissionDenied,
                false,
                "the role may not read the registered table",
            )));
        }
        Some(TableRecord::NotFound { .. } | TableRecord::DoesNotExist { .. }) | None => {
            return Err(PlanningError::Connector(ConnectorError::new(
                ErrorKind::NotFound,
                false,
                "the registered table is not found; the role may not see it",
            )));
        }
    };
    let stored = TABLE_TYPES_WITH_STORED_COLLATIONS.contains(&metadata.table_type.as_str());
    let byte_ordered_text = base_schema
        .fields()
        .iter()
        .map(|field| {
            let column = metadata
                .columns
                .iter()
                .find(|column| column.name == field.name())?;
            Some(stored && is_byte_ordered_text(column))
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            PlanningError::Connector(ConnectorError::new(
                ErrorKind::DoesNotExist,
                false,
                "a registered column no longer exists at the data source",
            ))
        })?;
    Ok((table, PlanningFacts { byte_ordered_text }))
}

/// The table types whose columns' `COLLATION_NAME` is the collation they
/// were created with. A view's column takes its collation from its query,
/// which `INFORMATION_SCHEMA` is not known to report, so text comparisons on
/// views stay local.
const TABLE_TYPES_WITH_STORED_COLLATIONS: [&str; 2] = ["BASE TABLE", "EVENT TABLE"];

/// Whether a column is `TEXT` that compares and orders its values as their
/// UTF-8 bytes, as the Analytics comparison does: one without a collation.
/// Every collation specification, even `rtrim` alone, changes how Snowflake
/// compares.
fn is_byte_ordered_text(column: &SnowflakeColumn) -> bool {
    column.data_type == "TEXT" && column.collation_name.is_none()
}

/// Whether Snowflake evaluates `expression` with its offered meaning.
///
/// Boolean composition and null tests follow SQL three-valued logic in both
/// places. A comparison qualifies only between operands of one type whose
/// Snowflake comparison agrees with the Analytics comparison
/// (`docs/analytics-types.md#comparison`):
///
/// - booleans, decimals, dates, timestamps, and `FLOAT` values order
///   identically; Snowflake, like Analytics, takes NaN as equal to itself
///   and larger than any other value, and -0 as equal to 0; literals state
///   their type, and a `TIMESTAMP_TZ` literal its UTC offset, and Snowflake
///   compares `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` values by their instant;
/// - text compares as bytes only on table columns without a collation;
///   Snowflake does not pad `CHAR` values, so they compare as they are
///   stored;
/// - binary values, times, and the types the mapping does not map stay
///   local.
pub(crate) fn runs_remotely(expression: &LogicalExpression, facts: &PlanningFacts) -> bool {
    match &expression.kind {
        LogicalExpressionKind::Field { .. } => true,
        LogicalExpressionKind::Literal(literal) => literal_runs_remotely(literal),
        LogicalExpressionKind::Unary { operand, .. } => runs_remotely(operand, facts),
        LogicalExpressionKind::Binary {
            operator,
            left,
            right,
        } => match operator {
            BinaryOperator::And | BinaryOperator::Or => {
                runs_remotely(left, facts) && runs_remotely(right, facts)
            }
            _ => comparison_runs_remotely(left, right, facts),
        },
        LogicalExpressionKind::UnsupportedScalarFunction { .. } => false,
    }
}

fn comparison_runs_remotely(
    left: &LogicalExpression,
    right: &LogicalExpression,
    facts: &PlanningFacts,
) -> bool {
    let operands = [left, right];
    let simple = operands.iter().all(|operand| {
        matches!(
            operand.kind,
            LogicalExpressionKind::Field { .. } | LogicalExpressionKind::Literal(_)
        ) && runs_remotely(operand, facts)
    });
    if !simple || left.data_type != right.data_type {
        return false;
    }
    match &left.data_type {
        AnalyticsType::Boolean
        | AnalyticsType::Double
        | AnalyticsType::Decimal(_)
        | AnalyticsType::Date
        | AnalyticsType::Timestamp
        | AnalyticsType::TimestampTz => true,
        AnalyticsType::Text => operands.iter().all(|operand| match operand.kind {
            LogicalExpressionKind::Field { position } => facts
                .byte_ordered_text
                .get(position)
                .copied()
                .unwrap_or(false),
            _ => true,
        }),
        _ => false,
    }
}

/// Whether Snowflake reads the literal as the same value.
///
/// Dates and timestamps are sent for years 1 through 9999.
fn literal_runs_remotely(literal: &LiteralValue) -> bool {
    match literal {
        LiteralValue::Date(days) => LITERAL_DAYS.contains(days),
        LiteralValue::Timestamp(micros) | LiteralValue::TimestampTz(micros) => {
            i32::try_from(micros.div_euclid(MICROS_PER_DAY))
                .is_ok_and(|days| LITERAL_DAYS.contains(&days))
        }
        LiteralValue::Blob(_)
        | LiteralValue::Time(_)
        | LiteralValue::Duration(_)
        | LiteralValue::Interval { .. }
        | LiteralValue::Logical { .. } => false,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use analytics_types::DecimalType;
    use connector_sdk::UnaryOperator;

    use super::*;

    fn facts(byte_ordered_text: &[bool]) -> PlanningFacts {
        PlanningFacts {
            byte_ordered_text: byte_ordered_text.to_vec(),
        }
    }

    fn field(position: usize, data_type: AnalyticsType) -> LogicalExpression {
        LogicalExpression {
            kind: LogicalExpressionKind::Field { position },
            data_type,
            nullable: true,
        }
    }

    fn literal(value: LiteralValue, data_type: AnalyticsType) -> LogicalExpression {
        LogicalExpression {
            kind: LogicalExpressionKind::Literal(value),
            data_type,
            nullable: true,
        }
    }

    fn binary(
        operator: BinaryOperator,
        left: LogicalExpression,
        right: LogicalExpression,
    ) -> LogicalExpression {
        LogicalExpression {
            kind: LogicalExpressionKind::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
            data_type: AnalyticsType::Boolean,
            nullable: true,
        }
    }

    fn unary(operator: UnaryOperator, operand: LogicalExpression) -> LogicalExpression {
        LogicalExpression {
            kind: LogicalExpressionKind::Unary {
                operator,
                operand: Box::new(operand),
            },
            data_type: AnalyticsType::Boolean,
            nullable: true,
        }
    }

    fn text(value: &str) -> LogicalExpression {
        literal(LiteralValue::Text(value.to_owned()), AnalyticsType::Text)
    }

    fn column(data_type: &str, collation_name: Option<&str>) -> SnowflakeColumn {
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
            collation_name: collation_name.map(str::to_owned),
            comment: None,
        }
    }

    #[test]
    fn same_type_comparisons_of_ordered_types_run_remotely() {
        let decimal = AnalyticsType::Decimal(DecimalType::new(38, 2).unwrap());
        let facts = facts(&[false]);
        for (left, right) in [
            (
                field(0, decimal.clone()),
                literal(
                    LiteralValue::Decimal {
                        value: 125,
                        precision: 38,
                        scale: 2,
                    },
                    decimal,
                ),
            ),
            (
                field(0, AnalyticsType::Double),
                literal(LiteralValue::Double(f64::NAN), AnalyticsType::Double),
            ),
            (
                field(0, AnalyticsType::Date),
                literal(LiteralValue::Date(0), AnalyticsType::Date),
            ),
            (
                field(0, AnalyticsType::TimestampTz),
                literal(LiteralValue::TimestampTz(0), AnalyticsType::TimestampTz),
            ),
            (
                field(0, AnalyticsType::Timestamp),
                literal(LiteralValue::Timestamp(0), AnalyticsType::Timestamp),
            ),
            (
                field(0, AnalyticsType::Boolean),
                literal(LiteralValue::Boolean(true), AnalyticsType::Boolean),
            ),
        ] {
            for operator in [
                BinaryOperator::Equal,
                BinaryOperator::NotEqual,
                BinaryOperator::LessThan,
                BinaryOperator::LessThanOrEqual,
                BinaryOperator::GreaterThan,
                BinaryOperator::GreaterThanOrEqual,
            ] {
                assert!(runs_remotely(
                    &binary(operator, left.clone(), right.clone()),
                    &facts
                ));
            }
        }
    }

    #[test]
    fn composition_and_null_tests_run_remotely_only_as_a_whole() {
        let decimal = AnalyticsType::Decimal(DecimalType::new(38, 0).unwrap());
        let facts = facts(&[false, false]);
        let remote = binary(
            BinaryOperator::Equal,
            field(0, decimal.clone()),
            literal(
                LiteralValue::Decimal {
                    value: 1,
                    precision: 38,
                    scale: 0,
                },
                decimal.clone(),
            ),
        );
        let local = binary(
            BinaryOperator::Equal,
            field(1, AnalyticsType::Text),
            text("a"),
        );
        let null_test = unary(UnaryOperator::IsNull, field(1, AnalyticsType::Text));
        assert!(runs_remotely(&null_test, &facts));
        assert!(runs_remotely(
            &unary(
                UnaryOperator::Not,
                binary(BinaryOperator::Or, remote.clone(), null_test.clone())
            ),
            &facts
        ));
        assert!(runs_remotely(
            &unary(UnaryOperator::IsNotNull, field(0, decimal)),
            &facts
        ));
        for operator in [BinaryOperator::And, BinaryOperator::Or] {
            assert!(!runs_remotely(
                &binary(operator, remote.clone(), local.clone()),
                &facts
            ));
        }
        assert!(!runs_remotely(&unary(UnaryOperator::Not, local), &facts));
    }

    #[test]
    fn text_runs_remotely_only_without_a_collation() {
        let columns = [
            column("TEXT", None),
            column("TEXT", None),
            column("TEXT", Some("en-ci")),
            column("TEXT", Some("rtrim")),
            column("TEXT", Some("utf8")),
            column("BINARY", None),
        ];
        let facts = facts(&columns.iter().map(is_byte_ordered_text).collect::<Vec<_>>());
        let compare = |position| {
            binary(
                BinaryOperator::LessThan,
                field(position, AnalyticsType::Text),
                text("it's \\ "),
            )
        };
        for position in 0..2 {
            assert!(runs_remotely(&compare(position), &facts), "{position}");
        }
        for position in 2..7 {
            assert!(!runs_remotely(&compare(position), &facts), "{position}");
        }
        assert!(runs_remotely(
            &binary(
                BinaryOperator::Equal,
                field(0, AnalyticsType::Text),
                field(1, AnalyticsType::Text)
            ),
            &facts
        ));
        assert!(!runs_remotely(
            &binary(
                BinaryOperator::Equal,
                field(0, AnalyticsType::Text),
                field(2, AnalyticsType::Text)
            ),
            &facts
        ));
    }

    #[test]
    fn mixed_types_and_unordered_types_stay_local() {
        let facts = facts(&[false, false, false]);
        let decimal = AnalyticsType::Decimal(DecimalType::new(38, 0).unwrap());
        let other_scale = AnalyticsType::Decimal(DecimalType::new(38, 2).unwrap());
        assert!(!runs_remotely(
            &binary(
                BinaryOperator::Equal,
                field(0, decimal),
                literal(
                    LiteralValue::Decimal {
                        value: 100,
                        precision: 38,
                        scale: 2
                    },
                    other_scale
                ),
            ),
            &facts
        ));
        assert!(!runs_remotely(
            &binary(
                BinaryOperator::Equal,
                field(1, AnalyticsType::Blob),
                literal(LiteralValue::Blob(vec![1]), AnalyticsType::Blob),
            ),
            &facts
        ));
        assert!(!runs_remotely(
            &binary(
                BinaryOperator::Equal,
                field(2, AnalyticsType::Time),
                literal(LiteralValue::Time(1), AnalyticsType::Time),
            ),
            &facts
        ));
        assert!(!runs_remotely(
            &LogicalExpression {
                kind: LogicalExpressionKind::UnsupportedScalarFunction {
                    uri: String::new(),
                    name: "upper".to_owned(),
                    arguments: vec![field(0, AnalyticsType::Text)],
                },
                data_type: AnalyticsType::Text,
                nullable: true,
            },
            &facts
        ));
    }

    #[test]
    fn dates_and_timestamps_outside_four_digit_years_stay_local() {
        let facts = facts(&[false, false]);
        let date = |days| {
            binary(
                BinaryOperator::Equal,
                field(0, AnalyticsType::Date),
                literal(LiteralValue::Date(days), AnalyticsType::Date),
            )
        };
        assert!(runs_remotely(&date(-719_162), &facts));
        assert!(runs_remotely(&date(2_932_896), &facts));
        assert!(!runs_remotely(&date(-719_163), &facts));
        assert!(!runs_remotely(&date(2_932_897), &facts));
        let timestamp = |micros| {
            binary(
                BinaryOperator::Equal,
                field(1, AnalyticsType::Timestamp),
                literal(LiteralValue::Timestamp(micros), AnalyticsType::Timestamp),
            )
        };
        assert!(runs_remotely(
            &timestamp(2_932_897 * MICROS_PER_DAY - 1),
            &facts
        ));
        assert!(!runs_remotely(
            &timestamp(2_932_897 * MICROS_PER_DAY),
            &facts
        ));
        assert!(!runs_remotely(&timestamp(i64::MIN), &facts));
    }
}
