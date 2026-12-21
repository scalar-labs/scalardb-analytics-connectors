//! Snowflake metadata read with SQL from each database's
//! `INFORMATION_SCHEMA`.
//!
//! The statements are text built from the request, and the conversions turn
//! their result rows into lists and source metadata without reaching
//! Snowflake, so each is checked on its own. Snowflake has an
//! `INFORMATION_SCHEMA` per database and none that spans the account, so
//! each statement reads one database. It shows only the objects the
//! session's role holds a privilege on, with names as stored: upper case
//! for unquoted identifiers.

use std::collections::BTreeMap;

use arrow_array::{Decimal128Array, RecordBatch};
use connector_sdk::{ConnectorError, NameFilter, NamespacePath, TableEntry};
use connector_sql::{
    SqlDialect,
    catalog::{column, required, text, unexpected_catalog_result},
};

use super::source_metadata::{SnowflakeColumn, SnowflakeTable, table_kind};
use crate::{SnowflakeConnector, dialect::string_literal};

/// The database Snowflake shares with every account, holding its own usage
/// views; the connector never lists or reads it.
const EXCLUDED_DATABASE: &str = "SNOWFLAKE";

/// The schema of each database that describes the database itself.
const INFORMATION_SCHEMA: &str = "INFORMATION_SCHEMA";

/// The table type of session-scoped temporary tables, which only the session
/// that created them sees.
const TEMPORARY_TABLE: &str = "TEMPORARY TABLE";

/// A table's database, schema, and name.
pub(crate) type TableKey = (String, String, String);

/// Whether the connector lists and reads the objects of a database.
pub(crate) fn is_read_database(database: &str) -> bool {
    database != EXCLUDED_DATABASE
}

/// Whether the connector lists and reads the objects of a schema.
fn is_read_schema(database: &str, schema: &str) -> bool {
    is_read_database(database) && schema != INFORMATION_SCHEMA
}

/// The `INFORMATION_SCHEMA` of a database, quoted.
fn information_schema(database: &str) -> String {
    format!(
        "{}.{INFORMATION_SCHEMA}",
        SnowflakeConnector::quote_identifier(database)
    )
}

/// A condition narrowing `column` to the filter's names, starting with
/// ` AND `; empty without a filter, and `FALSE` for an empty one.
fn name_condition(column: &str, filter: &NameFilter) -> String {
    match filter {
        None => String::new(),
        Some(names) if names.is_empty() => " AND FALSE".to_owned(),
        Some(names) => format!(
            " AND {column} IN ({})",
            names
                .iter()
                .map(|name| string_literal(name))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

// The database list.

/// Lists the databases the role can see, without querying a warehouse.
pub(crate) const DATABASES_SQL: &str = "SHOW TERSE DATABASES";

/// The databases of [`DATABASES_SQL`]'s rows that the connector reads, in
/// name order.
pub(crate) fn databases(batches: &[RecordBatch]) -> Result<Vec<String>, ConnectorError> {
    let mut databases = Vec::new();
    for batch in batches {
        let names = text(batch, named_column(batch, "name")?)?;
        for name in names {
            let name = required(name)?;
            if is_read_database(name) {
                databases.push(name.to_owned());
            }
        }
    }
    databases.sort();
    databases.dedup();
    Ok(databases)
}

/// The index of the column a `SHOW` command names `name`.
pub(crate) fn named_column(batch: &RecordBatch, name: &str) -> Result<usize, ConnectorError> {
    batch
        .schema()
        .index_of(name)
        .map_err(|_| unexpected_catalog_result())
}

// The namespace list.

/// Selects the schemas of `database`; `filter` applies to the schema name.
pub(crate) fn namespace_list_sql(database: &str, filter: &NameFilter) -> String {
    format!(
        "SELECT CATALOG_NAME, SCHEMA_NAME FROM {}.SCHEMATA \
         WHERE SCHEMA_NAME <> '{INFORMATION_SCHEMA}'{}",
        information_schema(database),
        name_condition("SCHEMA_NAME", filter)
    )
}

/// The namespaces of [`namespace_list_sql`]'s rows, `[database, schema]`,
/// without the excluded ones, in name order.
pub(crate) fn namespaces(batches: &[RecordBatch]) -> Result<Vec<NamespacePath>, ConnectorError> {
    let mut namespaces = Vec::new();
    for batch in batches {
        let (databases, schemas) = (text(batch, 0)?, text(batch, 1)?);
        for row in 0..batch.num_rows() {
            let (database, schema) = (required(databases[row])?, required(schemas[row])?);
            if is_read_schema(database, schema) {
                namespaces.push(vec![database.to_owned(), schema.to_owned()]);
            }
        }
    }
    namespaces.sort();
    Ok(namespaces
        .into_iter()
        .map(|names| NamespacePath { names })
        .collect())
}

// The table list.

/// Selects the tables of `database`; `namespaces` applies to the schema name
/// and `tables` to the table name.
pub(crate) fn table_list_sql(
    database: &str,
    namespaces: &NameFilter,
    tables: &NameFilter,
) -> String {
    format!(
        "SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, IS_DYNAMIC \
         FROM {}.TABLES WHERE TABLE_SCHEMA <> '{INFORMATION_SCHEMA}' \
         AND TABLE_TYPE <> '{TEMPORARY_TABLE}'{}{}",
        information_schema(database),
        name_condition("TABLE_SCHEMA", namespaces),
        name_condition("TABLE_NAME", tables)
    )
}

/// The tables of [`table_list_sql`]'s rows, without the excluded ones, in
/// name order.
pub(crate) fn table_entries(batches: &[RecordBatch]) -> Result<Vec<TableEntry>, ConnectorError> {
    let mut entries = Vec::new();
    for batch in batches {
        let (types, dynamic) = (text(batch, 3)?, text(batch, 4)?);
        for (row, (database, schema, name)) in row_tables(batch)?.into_iter().enumerate() {
            let table_type = required(types[row])?;
            if !is_read_table(&database, &schema, table_type) {
                continue;
            }
            let table = connector_sdk::TableReference::new(vec![database, schema, name])
                .map_err(|_| unexpected_catalog_result())?;
            entries.push(TableEntry {
                table,
                kind: table_kind(table_type, flag(dynamic[row])?),
            });
        }
    }
    entries.sort_by(|left, right| left.table.cmp(&right.table));
    Ok(entries)
}

/// Whether the connector lists and reads a table.
fn is_read_table(database: &str, schema: &str, table_type: &str) -> bool {
    is_read_schema(database, schema) && table_type != TEMPORARY_TABLE
}

/// A `YES` or `NO` flag; NULL, which views have, is `NO`.
fn flag(value: Option<&str>) -> Result<bool, ConnectorError> {
    match value {
        Some("YES") => Ok(true),
        Some("NO") | None => Ok(false),
        Some(_) => Err(unexpected_catalog_result()),
    }
}

// The table metadata request.

/// A condition selecting the rows of the requested `[schema, table]` pairs
/// of one database. `requested` must not be empty.
fn requested_condition(requested: &[[&str; 2]]) -> String {
    let tables: Vec<String> = requested
        .iter()
        .map(|[schema, name]| {
            format!(
                "(TABLE_SCHEMA = {} AND TABLE_NAME = {})",
                string_literal(schema),
                string_literal(name)
            )
        })
        .collect();
    format!("({})", tables.join(" OR "))
}

/// Selects the requested tables of `database`. `requested` must not be
/// empty.
pub(crate) fn tables_sql(database: &str, requested: &[[&str; 2]]) -> String {
    format!(
        "SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, IS_TRANSIENT, IS_DYNAMIC, \
                IS_ICEBERG, IS_HYBRID, COMMENT \
         FROM {}.TABLES WHERE {}",
        information_schema(database),
        requested_condition(requested)
    )
}

/// Selects the requested tables' columns. `requested` must not be empty.
pub(crate) fn columns_sql(database: &str, requested: &[[&str; 2]]) -> String {
    format!(
        "SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, \
                IS_NULLABLE, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION, \
                CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH, COLLATION_NAME, COMMENT \
         FROM {}.COLUMNS WHERE {}",
        information_schema(database),
        requested_condition(requested)
    )
}

/// The source metadata of each table in [`tables_sql`]'s rows, with its
/// columns from [`columns_sql`]'s rows and no keys yet, without the excluded
/// tables, keyed by database, schema, and name.
pub(crate) fn source_metadata(
    tables: &[RecordBatch],
    columns: &[RecordBatch],
) -> Result<BTreeMap<TableKey, SnowflakeTable>, ConnectorError> {
    let mut read = read_tables(tables)?;
    for (key, column) in read_columns(columns)? {
        if let Some(table) = read.get_mut(&key) {
            table.columns.push(column);
        }
    }
    for table in read.values_mut() {
        table.columns.sort_by_key(|column| column.ordinal_position);
    }
    Ok(read)
}

/// The table of each row, from its first three columns, which are never
/// NULL.
fn row_tables(batch: &RecordBatch) -> Result<Vec<TableKey>, ConnectorError> {
    let (databases, schemas, names) = (text(batch, 0)?, text(batch, 1)?, text(batch, 2)?);
    (0..batch.num_rows())
        .map(|row| {
            Ok((
                required(databases[row])?.to_owned(),
                required(schemas[row])?.to_owned(),
                required(names[row])?.to_owned(),
            ))
        })
        .collect()
}

/// The requested tables that are read, with no columns or keys yet.
fn read_tables(
    batches: &[RecordBatch],
) -> Result<BTreeMap<TableKey, SnowflakeTable>, ConnectorError> {
    let mut tables = BTreeMap::new();
    for batch in batches {
        let types = text(batch, 3)?;
        let flags = [
            text(batch, 4)?,
            text(batch, 5)?,
            text(batch, 6)?,
            text(batch, 7)?,
        ];
        let comments = text(batch, 8)?;
        for (row, (database, schema, name)) in row_tables(batch)?.into_iter().enumerate() {
            let table_type = required(types[row])?;
            if !is_read_table(&database, &schema, table_type) {
                continue;
            }
            let [transient, dynamic, iceberg, hybrid] = [
                flag(flags[0][row])?,
                flag(flags[1][row])?,
                flag(flags[2][row])?,
                flag(flags[3][row])?,
            ];
            tables.insert(
                (database.clone(), schema.clone(), name.clone()),
                SnowflakeTable {
                    database,
                    schema,
                    name,
                    table_type: table_type.to_owned(),
                    transient,
                    dynamic,
                    iceberg,
                    hybrid,
                    comment: comments[row].map(str::to_owned),
                    columns: Vec::new(),
                    primary_key: None,
                    unique_keys: Vec::new(),
                    foreign_keys: Vec::new(),
                },
            );
        }
    }
    Ok(tables)
}

fn read_columns(
    batches: &[RecordBatch],
) -> Result<Vec<(TableKey, SnowflakeColumn)>, ConnectorError> {
    let mut columns = Vec::new();
    for batch in batches {
        let (names, positions, nullable, types) = (
            text(batch, 3)?,
            integers(batch, 4)?,
            text(batch, 5)?,
            text(batch, 6)?,
        );
        let (precisions, scales, datetime_precisions, lengths, octet_lengths) = (
            integers(batch, 7)?,
            integers(batch, 8)?,
            integers(batch, 9)?,
            integers(batch, 10)?,
            integers(batch, 11)?,
        );
        let (collations, comments) = (text(batch, 12)?, text(batch, 13)?);
        for (row, table) in row_tables(batch)?.into_iter().enumerate() {
            let nullable = match required(nullable[row])? {
                "YES" => true,
                "NO" => false,
                _ => return Err(unexpected_catalog_result()),
            };
            let ordinal_position = positions[row]
                .and_then(|position| u32::try_from(position).ok())
                .ok_or_else(unexpected_catalog_result)?;
            columns.push((
                table,
                SnowflakeColumn {
                    name: required(names[row])?.to_owned(),
                    ordinal_position,
                    nullable,
                    data_type: required(types[row])?.to_owned(),
                    numeric_precision: precisions[row],
                    numeric_scale: scales[row],
                    datetime_precision: datetime_precisions[row],
                    character_maximum_length: lengths[row],
                    character_octet_length: octet_lengths[row],
                    collation_name: collations[row].map(str::to_owned),
                    comment: comments[row].map(str::to_owned),
                },
            ));
        }
    }
    Ok(columns)
}

/// The values of an integer catalog column, with NULL as `None`.
///
/// With `use_high_precision`, the driver returns Snowflake's `NUMBER`
/// columns as `Decimal128` of their declared scale, which is 0 for every
/// integer column the statements here select, from query results and from
/// `SHOW` results alike.
pub(crate) fn integers(
    batch: &RecordBatch,
    index: usize,
) -> Result<Vec<Option<i64>>, ConnectorError> {
    let numbers = column::<Decimal128Array>(batch, index)?;
    if numbers.scale() != 0 {
        return Err(unexpected_catalog_result());
    }
    numbers
        .iter()
        .map(|value| {
            value
                .map(|value| i64::try_from(value).map_err(|_| unexpected_catalog_result()))
                .transpose()
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{collections::BTreeSet, sync::Arc};

    use arrow_array::{ArrayRef, StringArray};
    use connector_sdk::{ErrorKind, TableKind};

    use super::*;

    /// A text column of a result batch.
    pub(crate) fn text_column(values: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    /// An integer column as the driver returns `NUMBER(p,0)`.
    pub(crate) fn number_column(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(
                values
                    .iter()
                    .map(|value| value.map(i128::from))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(9, 0)
            .unwrap(),
        )
    }

    /// A batch of text rows, every value present.
    fn text_rows(rows: &[&[&str]]) -> RecordBatch {
        let width = rows.first().map_or(0, |row| row.len());
        RecordBatch::try_from_iter((0..width).map(|index| {
            (
                format!("c{index}"),
                text_column(&rows.iter().map(|row| Some(row[index])).collect::<Vec<_>>()),
            )
        }))
        .unwrap()
    }

    fn filter(names: &[&str]) -> NameFilter {
        Some(
            names
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<BTreeSet<_>>(),
        )
    }

    #[test]
    fn databases_come_from_the_name_column_without_the_snowflake_database() {
        let batch = RecordBatch::try_from_iter([
            (
                "created_on",
                text_column(&[Some("x"), Some("y"), Some("z")]),
            ),
            (
                "name",
                text_column(&[
                    Some("SALES"),
                    Some("SNOWFLAKE"),
                    Some("SNOWFLAKE_SAMPLE_DATA"),
                ]),
            ),
            (
                "kind",
                text_column(&[
                    Some("STANDARD"),
                    Some("APPLICATION"),
                    Some("IMPORTED DATABASE"),
                ]),
            ),
        ])
        .unwrap();
        assert_eq!(
            databases(&[batch]).unwrap(),
            ["SALES", "SNOWFLAKE_SAMPLE_DATA"]
        );
        let unnamed = text_rows(&[&["SALES"]]);
        assert_eq!(
            databases(&[unnamed]).unwrap_err().kind(),
            ErrorKind::Internal
        );
    }

    #[test]
    fn the_namespace_list_reads_one_database_and_narrows_by_schema_name() {
        assert_eq!(
            namespace_list_sql("SALES", &None),
            "SELECT CATALOG_NAME, SCHEMA_NAME FROM \"SALES\".INFORMATION_SCHEMA.SCHEMATA \
             WHERE SCHEMA_NAME <> 'INFORMATION_SCHEMA'"
        );
        assert_eq!(
            namespace_list_sql("my\"db", &filter(&["PUBLIC", "it's"])),
            "SELECT CATALOG_NAME, SCHEMA_NAME FROM \"my\"\"db\".INFORMATION_SCHEMA.SCHEMATA \
             WHERE SCHEMA_NAME <> 'INFORMATION_SCHEMA' AND SCHEMA_NAME IN ('PUBLIC', 'it''s')"
        );
        assert!(namespace_list_sql("SALES", &filter(&[])).ends_with(" AND FALSE"));
    }

    #[test]
    fn namespaces_are_database_and_schema_without_the_excluded_ones() {
        let batch = text_rows(&[
            &["SALES", "PUBLIC"],
            &["SALES", "INFORMATION_SCHEMA"],
            &["SNOWFLAKE", "ACCOUNT_USAGE"],
            &["SALES", "Archive"],
        ]);
        assert_eq!(
            namespaces(&[batch]).unwrap(),
            [["SALES", "Archive"], ["SALES", "PUBLIC"]]
                .map(|names| NamespacePath {
                    names: names.map(str::to_owned).to_vec()
                })
                .to_vec()
        );
    }

    #[test]
    fn the_table_list_narrows_by_schema_and_table_name() {
        assert_eq!(
            table_list_sql("SALES", &filter(&["PUBLIC"]), &filter(&["ORDERS"])),
            "SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, IS_DYNAMIC \
             FROM \"SALES\".INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA' \
             AND TABLE_TYPE <> 'TEMPORARY TABLE' AND TABLE_SCHEMA IN ('PUBLIC') \
             AND TABLE_NAME IN ('ORDERS')"
        );
    }

    #[test]
    fn table_entries_have_their_kinds_without_the_excluded_ones() {
        let rows: [[Option<&str>; 5]; 8] = [
            [
                Some("SALES"),
                Some("PUBLIC"),
                Some("ORDERS"),
                Some("BASE TABLE"),
                Some("NO"),
            ],
            [
                Some("SALES"),
                Some("PUBLIC"),
                Some("DAILY"),
                Some("BASE TABLE"),
                Some("YES"),
            ],
            [
                Some("SALES"),
                Some("PUBLIC"),
                Some("FILES"),
                Some("EXTERNAL TABLE"),
                Some("NO"),
            ],
            [
                Some("SALES"),
                Some("PUBLIC"),
                Some("RECENT"),
                Some("VIEW"),
                None,
            ],
            [
                Some("SALES"),
                Some("PUBLIC"),
                Some("TOTALS"),
                Some("MATERIALIZED VIEW"),
                Some("NO"),
            ],
            [
                Some("SALES"),
                Some("PUBLIC"),
                Some("SCRATCH"),
                Some("TEMPORARY TABLE"),
                Some("NO"),
            ],
            [
                Some("SALES"),
                Some("INFORMATION_SCHEMA"),
                Some("TABLES"),
                Some("VIEW"),
                None,
            ],
            [
                Some("SNOWFLAKE"),
                Some("ACCOUNT_USAGE"),
                Some("QUERY_HISTORY"),
                Some("VIEW"),
                None,
            ],
        ];
        let batch = RecordBatch::try_from_iter((0..5).map(|index| {
            (
                format!("c{index}"),
                text_column(&rows.iter().map(|row| row[index]).collect::<Vec<_>>()),
            )
        }))
        .unwrap();
        let listed: Vec<(String, TableKind)> = table_entries(&[batch])
            .unwrap()
            .into_iter()
            .map(|entry| (entry.table.names().join("."), entry.kind))
            .collect();
        assert_eq!(
            listed,
            [
                (
                    "SALES.PUBLIC.DAILY",
                    TableKind::Other("DYNAMIC TABLE".to_owned())
                ),
                ("SALES.PUBLIC.FILES", TableKind::External),
                ("SALES.PUBLIC.ORDERS", TableKind::Table),
                ("SALES.PUBLIC.RECENT", TableKind::View),
                (
                    "SALES.PUBLIC.TOTALS",
                    TableKind::Other("MATERIALIZED VIEW".to_owned())
                ),
            ]
            .map(|(name, kind)| (name.to_owned(), kind))
            .to_vec()
        );
    }

    #[test]
    fn metadata_statements_select_the_requested_tables_of_one_database() {
        let requested = [["PUBLIC", "ORDERS"], ["CRM", "it's"]];
        let condition = "((TABLE_SCHEMA = 'PUBLIC' AND TABLE_NAME = 'ORDERS') \
                         OR (TABLE_SCHEMA = 'CRM' AND TABLE_NAME = 'it''s'))";
        assert_eq!(
            tables_sql("SALES", &requested),
            format!(
                "SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, IS_TRANSIENT, \
                 IS_DYNAMIC, IS_ICEBERG, IS_HYBRID, COMMENT \
                 FROM \"SALES\".INFORMATION_SCHEMA.TABLES WHERE {condition}"
            )
        );
        let columns = columns_sql("SALES", &requested);
        assert!(columns.starts_with("SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME"));
        assert!(columns.contains("FROM \"SALES\".INFORMATION_SCHEMA.COLUMNS"));
        assert!(columns.ends_with(&format!("WHERE {condition}")));
    }

    pub(crate) fn tables_batch() -> RecordBatch {
        let text = |values: [Option<&str>; 3]| text_column(&values);
        RecordBatch::try_from_iter([
            ("TABLE_CATALOG", text([Some("SALES"); 3])),
            ("TABLE_SCHEMA", text([Some("PUBLIC"); 3])),
            (
                "TABLE_NAME",
                text([Some("ORDERS"), Some("LINES"), Some("SCRATCH")]),
            ),
            (
                "TABLE_TYPE",
                text([
                    Some("BASE TABLE"),
                    Some("BASE TABLE"),
                    Some("TEMPORARY TABLE"),
                ]),
            ),
            ("IS_TRANSIENT", text([Some("NO"), Some("YES"), Some("NO")])),
            ("IS_DYNAMIC", text([Some("NO"), Some("NO"), Some("NO")])),
            ("IS_ICEBERG", text([Some("NO"), Some("NO"), Some("NO")])),
            ("IS_HYBRID", text([Some("YES"), Some("NO"), Some("NO")])),
            ("COMMENT", text([Some("All orders"), None, None])),
        ])
        .unwrap()
    }

    /// One column row: table, column, position, nullability, type,
    /// precision, scale, datetime precision, length, octet length, and
    /// collation.
    type ColumnRow<'a> = (
        &'a str,
        &'a str,
        i64,
        &'a str,
        &'a str,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<&'a str>,
    );

    pub(crate) fn columns_batch() -> RecordBatch {
        let rows: [ColumnRow<'_>; 5] = [
            (
                "ORDERS",
                "NOTE",
                2,
                "YES",
                "TEXT",
                None,
                None,
                None,
                Some(100),
                None,
                Some("en-ci"),
            ),
            (
                "ORDERS",
                "ID",
                1,
                "NO",
                "NUMBER",
                Some(38),
                Some(0),
                None,
                None,
                None,
                None,
            ),
            (
                "LINES",
                "PLACED_AT",
                2,
                "YES",
                "TIMESTAMP_NTZ",
                None,
                None,
                Some(9),
                None,
                None,
                None,
            ),
            (
                "LINES",
                "RECEIPT",
                3,
                "YES",
                "BINARY",
                None,
                None,
                None,
                None,
                Some(8_388_608),
                None,
            ),
            (
                "LINES",
                "ORDER_ID",
                1,
                "NO",
                "NUMBER",
                Some(38),
                Some(0),
                None,
                None,
                None,
                None,
            ),
        ];
        RecordBatch::try_from_iter([
            ("TABLE_CATALOG", text_column(&[Some("SALES"); 5])),
            ("TABLE_SCHEMA", text_column(&[Some("PUBLIC"); 5])),
            ("TABLE_NAME", text_column(&rows.map(|row| Some(row.0)))),
            ("COLUMN_NAME", text_column(&rows.map(|row| Some(row.1)))),
            (
                "ORDINAL_POSITION",
                number_column(&rows.map(|row| Some(row.2))),
            ),
            ("IS_NULLABLE", text_column(&rows.map(|row| Some(row.3)))),
            ("DATA_TYPE", text_column(&rows.map(|row| Some(row.4)))),
            ("NUMERIC_PRECISION", number_column(&rows.map(|row| row.5))),
            ("NUMERIC_SCALE", number_column(&rows.map(|row| row.6))),
            ("DATETIME_PRECISION", number_column(&rows.map(|row| row.7))),
            (
                "CHARACTER_MAXIMUM_LENGTH",
                number_column(&rows.map(|row| row.8)),
            ),
            (
                "CHARACTER_OCTET_LENGTH",
                number_column(&rows.map(|row| row.9)),
            ),
            ("COLLATION_NAME", text_column(&rows.map(|row| row.10))),
            ("COMMENT", text_column(&[None; 5])),
        ])
        .unwrap()
    }

    #[test]
    fn source_metadata_assembles_the_columns_of_each_read_table() {
        let read = source_metadata(&[tables_batch()], &[columns_batch()]).unwrap();
        assert_eq!(
            read.keys()
                .map(|(_, _, name)| name.as_str())
                .collect::<Vec<_>>(),
            ["LINES", "ORDERS"],
            "the temporary table is not read"
        );
        let orders = &read[&("SALES".to_owned(), "PUBLIC".to_owned(), "ORDERS".to_owned())];
        assert_eq!(orders.table_type, "BASE TABLE");
        assert!(orders.hybrid && !orders.transient && !orders.dynamic && !orders.iceberg);
        assert_eq!(orders.comment.as_deref(), Some("All orders"));
        assert_eq!(
            orders.columns,
            [
                SnowflakeColumn {
                    name: "ID".to_owned(),
                    ordinal_position: 1,
                    nullable: false,
                    data_type: "NUMBER".to_owned(),
                    numeric_precision: Some(38),
                    numeric_scale: Some(0),
                    datetime_precision: None,
                    character_maximum_length: None,
                    character_octet_length: None,
                    collation_name: None,
                    comment: None,
                },
                SnowflakeColumn {
                    name: "NOTE".to_owned(),
                    ordinal_position: 2,
                    nullable: true,
                    data_type: "TEXT".to_owned(),
                    numeric_precision: None,
                    numeric_scale: None,
                    datetime_precision: None,
                    character_maximum_length: Some(100),
                    character_octet_length: None,
                    collation_name: Some("en-ci".to_owned()),
                    comment: None,
                },
            ]
        );
        let lines = &read[&("SALES".to_owned(), "PUBLIC".to_owned(), "LINES".to_owned())];
        assert!(lines.transient);
        assert_eq!(lines.columns[1].datetime_precision, Some(9));
        let receipt = &lines.columns[2];
        assert_eq!(
            (
                receipt.character_maximum_length,
                receipt.character_octet_length
            ),
            (None, Some(8_388_608))
        );
        assert_eq!(receipt.data_source_type(), "BINARY(8388608)");
    }

    #[test]
    fn rows_of_another_shape_are_an_unexpected_catalog_result() {
        let mut columns = columns_batch().columns().to_vec();
        columns[5] = text_column(&[Some("MAYBE"); 5]);
        let schema = columns_batch().schema();
        let columns = RecordBatch::try_new(schema, columns).unwrap();
        assert_eq!(
            source_metadata(&[tables_batch()], &[columns])
                .unwrap_err()
                .kind(),
            ErrorKind::Internal
        );
        let mut tables = tables_batch().columns().to_vec();
        tables[7] = text_column(&[Some("1"); 3]);
        let tables = RecordBatch::try_new(tables_batch().schema(), tables).unwrap();
        assert!(source_metadata(&[tables], &[]).is_err());
        let wrong_shape = text_rows(&[&["SALES", "PUBLIC"]]);
        assert!(source_metadata(&[wrong_shape], &[]).is_err());
    }

    #[test]
    fn integers_are_read_from_scale_zero_decimals() {
        let scaled: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(70), None])
                .with_precision_and_scale(9, 1)
                .unwrap(),
        );
        let batch = RecordBatch::try_from_iter([
            ("a", number_column(&[Some(7), None])),
            ("b", scaled),
            ("c", text_column(&[Some("1"), None])),
        ])
        .unwrap();
        assert_eq!(integers(&batch, 0).unwrap(), [Some(7), None]);
        for index in 1..4 {
            assert!(integers(&batch, index).is_err(), "{index}");
        }
    }
}
