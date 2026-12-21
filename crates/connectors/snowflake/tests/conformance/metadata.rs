//! The metadata the contract expects of the fixture's objects.
//!
//! The Data Source types below are `INFORMATION_SCHEMA.COLUMNS`' `DATA_TYPE`
//! and parameters as Snowflake documents them, such as the default length
//! of `VARCHAR`; the suite checks them. Which length column Snowflake fills
//! for `BINARY` is not documented, so its expectation follows the account.

use std::collections::BTreeSet;

use analytics_types::{AnalyticsType, DecimalType};
use connector_sdk::{
    Column, ColumnType, Constraint, ConstraintKind, Listed, NameFilter, NamespacePath, Reported,
    TableEntry, TableKind, TableMetadata, UniqueKind, UnsupportedReason,
    conformance::{ExpectedRecord, MetadataCase, MetadataRequest},
};

use super::SnowflakeFixture;

pub fn cases(fixture: &SnowflakeFixture) -> Vec<MetadataCase> {
    let (schema, other) = (fixture.schema.as_str(), fixture.other_schema.as_str());
    let database = fixture.account.database.as_str();
    let case = |name, request| MetadataCase {
        name,
        options: fixture.credential_options(),
        request,
    };
    let namespace = |schema: &str| {
        Listed::Item(NamespacePath {
            names: vec![database.to_owned(), schema.to_owned()],
        })
    };
    let entry = |schema: &str, name: &str, kind| {
        Listed::Item(TableEntry {
            table: fixture.reference(schema, name),
            kind,
        })
    };
    let lower_schema = schema.to_lowercase();
    vec![
        case(
            "schemas are listed in the database, without INFORMATION_SCHEMA",
            MetadataRequest::Namespaces {
                filter: names(&[schema, other, &lower_schema, "INFORMATION_SCHEMA"]),
                expected: vec![namespace(schema), namespace(other)],
            },
        ),
        case(
            "a schema's tables are listed with their kinds and exact names",
            MetadataRequest::Tables {
                namespaces: names(&[schema]),
                tables: names(&["PARENT", "PARENT_VIEW", "VALUE_TYPES", "Mixed", "MIXED"]),
                expected: vec![
                    entry(schema, "Mixed", TableKind::Table),
                    entry(schema, "PARENT", TableKind::Table),
                    entry(schema, "PARENT_VIEW", TableKind::View),
                    entry(schema, "VALUE_TYPES", TableKind::Table),
                ],
            },
        ),
        case(
            "table names are matched in every listed schema",
            MetadataRequest::Tables {
                namespaces: names(&[schema, other]),
                tables: names(&["PARENT"]),
                expected: vec![
                    entry(schema, "PARENT", TableKind::Table),
                    entry(other, "PARENT", TableKind::Table),
                ],
            },
        ),
        case(
            "table metadata follows the type mapping",
            MetadataRequest::TableMetadata {
                tables: vec![
                    fixture.reference(schema, "VALUE_TYPES"),
                    fixture.reference(schema, "PARENT"),
                    fixture.reference(schema, "CHILD"),
                    fixture.reference(schema, "PARENT_VIEW"),
                    fixture.reference(schema, "Mixed"),
                    fixture.reference(other, "PARENT"),
                    fixture.reference(schema, "MISSING"),
                    fixture.reference(&lower_schema, "PARENT"),
                    fixture.reference("INFORMATION_SCHEMA", "TABLES"),
                ],
                expected: vec![
                    ExpectedRecord::Read(value_types(fixture)),
                    ExpectedRecord::Read(parent(fixture)),
                    ExpectedRecord::Read(child(fixture)),
                    ExpectedRecord::Read(parent_view(fixture)),
                    ExpectedRecord::Read(table(
                        fixture,
                        schema,
                        "Mixed",
                        TableKind::Table,
                        columns(vec![("lower", true, number(38, 0))]),
                        Vec::new(),
                    )),
                    ExpectedRecord::Read(table(
                        fixture,
                        other,
                        "PARENT",
                        TableKind::Table,
                        columns(vec![("ID", true, number(38, 0))]),
                        Vec::new(),
                    )),
                    // INFORMATION_SCHEMA shows only what the role may see,
                    // and names are compared exactly; the connector does not
                    // read INFORMATION_SCHEMA itself.
                    ExpectedRecord::NotFound,
                    ExpectedRecord::NotFound,
                    ExpectedRecord::NotFound,
                ],
            },
        ),
    ]
}

fn names(names: &[&str]) -> NameFilter {
    Some(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>(),
    )
}

fn mapped(data_source_type: &str, analytics_type: AnalyticsType) -> ColumnType {
    ColumnType::Mapped {
        data_source_type: data_source_type.to_owned(),
        analytics_type,
    }
}

fn unsupported(data_source_type: &str, reason: UnsupportedReason) -> ColumnType {
    ColumnType::Unsupported {
        data_source_type: data_source_type.to_owned(),
        reason,
    }
}

/// `NUMBER(p,s)`, which is `Decimal(p,s)`.
fn number(precision: u8, scale: i8) -> ColumnType {
    mapped(
        &format!("NUMBER({precision},{scale})"),
        AnalyticsType::Decimal(DecimalType::new(precision, scale).unwrap()),
    )
}

/// Columns numbered from 1; Snowflake offers no column identifiers through
/// `INFORMATION_SCHEMA`.
fn columns(columns: Vec<(&str, bool, ColumnType)>) -> Vec<Column> {
    columns
        .into_iter()
        .zip(1..)
        .map(|((name, nullable, ty), ordinal)| Column {
            name: name.to_owned(),
            ordinal,
            nullable,
            source_id: Reported::NotOffered,
            ty,
        })
        .collect()
}

/// Table metadata as the connector derives it: no identifiers, no hidden
/// columns, and the keys.
fn table(
    fixture: &SnowflakeFixture,
    schema: &str,
    name: &str,
    kind: TableKind,
    columns: Vec<Column>,
    constraints: Vec<Constraint>,
) -> TableMetadata {
    TableMetadata::new(
        fixture.reference(schema, name),
        kind,
        Reported::NotOffered,
        columns,
        false,
        Reported::Value(constraints),
    )
}

fn value_types(fixture: &SnowflakeFixture) -> TableMetadata {
    use AnalyticsType::*;
    table(
        fixture,
        &fixture.schema,
        "VALUE_TYPES",
        TableKind::Table,
        columns(vec![
            ("ID", false, number(38, 0)),
            ("BIG", true, number(38, 0)),
            ("NARROW", true, number(5, 2)),
            ("MEDIUM", true, number(18, 4)),
            ("WIDEST", true, number(38, 4)),
            ("RATIO", true, mapped("FLOAT", Double)),
            ("LABEL", true, mapped("TEXT(16777216)", Text)),
            ("BOUNDED", true, mapped("TEXT(10)", Text)),
            ("FIXED", true, mapped("TEXT(5)", Text)),
            ("BYTES", true, mapped(&binary_type(fixture), Blob)),
            ("DAY", true, mapped("DATE", Date)),
            ("MOMENT", true, mapped("TIME(9)", Time)),
            ("WHOLE_SECONDS", true, mapped("TIME(0)", Time)),
            ("STAMP", true, mapped("TIMESTAMP_NTZ(9)", Timestamp)),
            ("STAMP_MILLIS", true, mapped("TIMESTAMP_NTZ(3)", Timestamp)),
            (
                "LOCAL_INSTANT",
                true,
                mapped("TIMESTAMP_LTZ(9)", TimestampTz),
            ),
            (
                "OFFSET_INSTANT",
                true,
                mapped("TIMESTAMP_TZ(6)", TimestampTz),
            ),
            ("FLAG", true, mapped("BOOLEAN", Boolean)),
            (
                "FOLDED",
                true,
                mapped("TEXT(16777216) COLLATE 'en-ci'", Text),
            ),
            (
                "ODD_TIME",
                true,
                unsupported("TIME(7)", UnsupportedReason::MappingNotImplemented),
            ),
            (
                "DOCUMENT",
                true,
                unsupported("VARIANT", UnsupportedReason::NotMapped),
            ),
        ]),
        Vec::new(),
    )
}

/// The Data Source type of `VALUE_TYPES.BYTES`, a `BINARY` declared without
/// a length. Snowflake's documentation gives its default length, 8388608
/// bytes, but not whether `INFORMATION_SCHEMA.COLUMNS` reports it in
/// `CHARACTER_MAXIMUM_LENGTH` (an account run showed NULL) or
/// `CHARACTER_OCTET_LENGTH`. A length the account reports must be that
/// default; with none, the type is bare `BINARY`.
fn binary_type(fixture: &SnowflakeFixture) -> String {
    for column in ["CHARACTER_MAXIMUM_LENGTH", "CHARACTER_OCTET_LENGTH"] {
        let reported = fixture.account.try_sql(&format!(
            "SELECT {column} FROM \"{}\".INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'VALUE_TYPES' \
             AND COLUMN_NAME = 'BYTES'",
            fixture.account.database.replace('"', "\"\""),
            fixture.schema.replace('\'', "''")
        ));
        eprintln!("VALUE_TYPES.BYTES {column}: {reported:?}");
    }
    let lengths = fixture
        .account
        .try_sql(&format!(
            "SELECT COALESCE(CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH) \
             FROM \"{}\".INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'VALUE_TYPES' \
             AND COLUMN_NAME = 'BYTES'",
            fixture.account.database.replace('"', "\"\""),
            fixture.schema.replace('\'', "''")
        ))
        .expect("the fixture reads its column's length");
    match lengths.as_slice() {
        [Some(length)] => {
            assert_eq!(*length, 8_388_608, "BINARY's default length");
            format!("BINARY({length})")
        }
        [None] => "BINARY".to_owned(),
        other => panic!("one BYTES column, not {other:?}"),
    }
}

/// A key of a standard table, which Snowflake does not enforce.
fn key(name: &str, kind: ConstraintKind) -> Constraint {
    Constraint {
        name: name.to_owned(),
        enforced: false,
        kind,
    }
}

fn primary_key(name: &str) -> Constraint {
    key(
        name,
        ConstraintKind::PrimaryKey {
            columns: vec!["ID".to_owned()],
        },
    )
}

fn parent(fixture: &SnowflakeFixture) -> TableMetadata {
    table(
        fixture,
        &fixture.schema,
        "PARENT",
        TableKind::Table,
        columns(vec![
            ("ID", false, number(38, 0)),
            ("LABEL", true, mapped("TEXT(16777216)", AnalyticsType::Text)),
        ]),
        vec![
            primary_key("PARENT_PK"),
            key(
                "PARENT_LABEL_UK",
                ConstraintKind::Unique {
                    columns: vec!["LABEL".to_owned()],
                    kind: UniqueKind::Constraint,
                    condition: None,
                },
            ),
        ],
    )
}

fn child(fixture: &SnowflakeFixture) -> TableMetadata {
    table(
        fixture,
        &fixture.schema,
        "CHILD",
        TableKind::Table,
        columns(vec![
            ("ID", false, number(38, 0)),
            ("PARENT_ID", true, number(38, 0)),
        ]),
        vec![
            primary_key("CHILD_PK"),
            key(
                "CHILD_PARENT_FK",
                ConstraintKind::ForeignKey {
                    columns: vec!["PARENT_ID".to_owned()],
                    referenced_table: fixture.reference(&fixture.schema, "PARENT"),
                    referenced_columns: vec!["ID".to_owned()],
                },
            ),
        ],
    )
}

fn parent_view(fixture: &SnowflakeFixture) -> TableMetadata {
    table(
        fixture,
        &fixture.schema,
        "PARENT_VIEW",
        TableKind::View,
        columns(vec![("ID", false, number(38, 0))]),
        Vec::new(),
    )
}
