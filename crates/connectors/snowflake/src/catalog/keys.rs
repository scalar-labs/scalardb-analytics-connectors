//! Primary, unique, and foreign keys read with `SHOW ... KEYS`.
//!
//! Snowflake's `INFORMATION_SCHEMA` names a table's constraints but not
//! their columns: it has no `KEY_COLUMN_USAGE`. The `SHOW PRIMARY KEYS`,
//! `SHOW UNIQUE KEYS`, and `SHOW IMPORTED KEYS` commands list one row per key
//! column of the tables in a schema, and run without a warehouse. Their
//! output columns are read by name, as Snowflake documents them in lower
//! case.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use connector_sdk::ConnectorError;
use connector_sql::{
    SqlDialect,
    catalog::{required, text, unexpected_catalog_result},
};

use super::{
    information_schema::{TableKey, integers, named_column},
    source_metadata::{
        SnowflakeForeignKey, SnowflakeKey, SnowflakeReferencedTable, SnowflakeTable,
    },
};
use crate::SnowflakeConnector;

/// The three key listings of the tables in `schema` of `database`, in the
/// order [`add_keys`] takes their results.
pub(crate) fn keys_sql(database: &str, schema: &str) -> [String; 3] {
    let schema = format!(
        "{}.{}",
        SnowflakeConnector::quote_identifier(database),
        SnowflakeConnector::quote_identifier(schema)
    );
    [
        format!("SHOW PRIMARY KEYS IN SCHEMA {schema}"),
        format!("SHOW UNIQUE KEYS IN SCHEMA {schema}"),
        format!("SHOW IMPORTED KEYS IN SCHEMA {schema}"),
    ]
}

/// Adds the keys of [`keys_sql`]'s results to the tables read.
///
/// Keys of tables that were not requested or not read are ignored.
pub(crate) fn add_keys(
    tables: &mut BTreeMap<TableKey, SnowflakeTable>,
    [primary, unique, imported]: [&[RecordBatch]; 3],
) -> Result<(), ConnectorError> {
    for ((table, name), key) in own_keys(primary)? {
        if let Some(table) = tables.get_mut(&table) {
            table.primary_key = Some(key.into_key(name)?);
        }
    }
    for ((table, name), key) in own_keys(unique)? {
        if let Some(table) = tables.get_mut(&table) {
            table.unique_keys.push(key.into_key(name)?);
        }
    }
    for ((table, name), key) in foreign_keys(imported)? {
        if let Some(table) = tables.get_mut(&table) {
            table.foreign_keys.push(key.into_foreign_key(name)?);
        }
    }
    for table in tables.values_mut() {
        table.unique_keys.sort_by(|a, b| a.name.cmp(&b.name));
        table.foreign_keys.sort_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(())
}

/// One key as its column rows give it.
#[derive(Default)]
struct KeyRows {
    /// Each key column and, for a foreign key, the column it references,
    /// by `key_sequence`.
    columns: BTreeMap<i64, (String, Option<(TableKey, String)>)>,
    rely: bool,
}

impl KeyRows {
    fn add(
        &mut self,
        sequence: Option<i64>,
        column: &str,
        referenced: Option<(TableKey, String)>,
        rely: bool,
    ) -> Result<(), ConnectorError> {
        let sequence = sequence.ok_or_else(unexpected_catalog_result)?;
        let previous = self
            .columns
            .insert(sequence, (column.to_owned(), referenced));
        if previous.is_some() {
            return Err(unexpected_catalog_result());
        }
        self.rely |= rely;
        Ok(())
    }

    fn into_key(self, name: String) -> Result<SnowflakeKey, ConnectorError> {
        Ok(SnowflakeKey {
            name,
            columns: self
                .columns
                .into_values()
                .map(|(column, _)| column)
                .collect(),
            rely: self.rely,
        })
    }

    /// The foreign key; it references one table, and when some referenced
    /// column is not named, the reference is unknown.
    fn into_foreign_key(self, name: String) -> Result<SnowflakeForeignKey, ConnectorError> {
        let rely = self.rely;
        let (columns, referenced): (Vec<String>, Vec<Option<(TableKey, String)>>) =
            self.columns.into_values().unzip();
        let referenced = match referenced.into_iter().collect::<Option<Vec<_>>>() {
            None => None,
            Some(referenced) => {
                let (tables, referenced_columns): (Vec<TableKey>, Vec<String>) =
                    referenced.into_iter().unzip();
                let Some(first) = tables.first() else {
                    return Err(unexpected_catalog_result());
                };
                if tables.iter().any(|other| other != first) {
                    return Err(unexpected_catalog_result());
                }
                let (database, schema, table) = first.clone();
                Some(SnowflakeReferencedTable {
                    database,
                    schema,
                    table,
                    columns: referenced_columns,
                })
            }
        };
        Ok(SnowflakeForeignKey {
            name,
            columns,
            referenced,
            rely,
        })
    }
}

/// The `rely` value of `SHOW ... KEYS`, `true` or `false`.
fn rely(value: Option<&str>) -> Result<bool, ConnectorError> {
    match value {
        Some("true") => Ok(true),
        Some("false") | None => Ok(false),
        Some(_) => Err(unexpected_catalog_result()),
    }
}

/// Groups `SHOW PRIMARY KEYS` or `SHOW UNIQUE KEYS` rows by table and
/// constraint name.
fn own_keys(
    batches: &[RecordBatch],
) -> Result<BTreeMap<(TableKey, String), KeyRows>, ConnectorError> {
    let mut keys: BTreeMap<(TableKey, String), KeyRows> = BTreeMap::new();
    for batch in batches {
        let column = |name: &str| named_column(batch, name);
        let databases = text(batch, column("database_name")?)?;
        let schemas = text(batch, column("schema_name")?)?;
        let tables = text(batch, column("table_name")?)?;
        let columns = text(batch, column("column_name")?)?;
        let sequences = integers(batch, column("key_sequence")?)?;
        let names = text(batch, column("constraint_name")?)?;
        let relies = text(batch, column("rely")?)?;
        for row in 0..batch.num_rows() {
            let table = (
                required(databases[row])?.to_owned(),
                required(schemas[row])?.to_owned(),
                required(tables[row])?.to_owned(),
            );
            keys.entry((table, required(names[row])?.to_owned()))
                .or_default()
                .add(
                    sequences[row],
                    required(columns[row])?,
                    None,
                    rely(relies[row])?,
                )?;
        }
    }
    Ok(keys)
}

/// Groups `SHOW IMPORTED KEYS` rows by the foreign key's table and name.
fn foreign_keys(
    batches: &[RecordBatch],
) -> Result<BTreeMap<(TableKey, String), KeyRows>, ConnectorError> {
    let mut keys: BTreeMap<(TableKey, String), KeyRows> = BTreeMap::new();
    for batch in batches {
        let column = |name: &str| named_column(batch, name);
        let texts = |name: &str| text(batch, column(name)?);
        let (fk_databases, fk_schemas, fk_tables, fk_columns) = (
            texts("fk_database_name")?,
            texts("fk_schema_name")?,
            texts("fk_table_name")?,
            texts("fk_column_name")?,
        );
        let (pk_databases, pk_schemas, pk_tables, pk_columns) = (
            texts("pk_database_name")?,
            texts("pk_schema_name")?,
            texts("pk_table_name")?,
            texts("pk_column_name")?,
        );
        let sequences = integers(batch, column("key_sequence")?)?;
        let (names, relies) = (texts("fk_name")?, texts("rely")?);
        for row in 0..batch.num_rows() {
            let table = (
                required(fk_databases[row])?.to_owned(),
                required(fk_schemas[row])?.to_owned(),
                required(fk_tables[row])?.to_owned(),
            );
            let referenced = match (
                pk_databases[row],
                pk_schemas[row],
                pk_tables[row],
                pk_columns[row],
            ) {
                (Some(database), Some(schema), Some(table), Some(column))
                    if [database, schema, table, column]
                        .iter()
                        .all(|name| !name.is_empty()) =>
                {
                    Some((
                        (database.to_owned(), schema.to_owned(), table.to_owned()),
                        column.to_owned(),
                    ))
                }
                _ => None,
            };
            keys.entry((table, required(names[row])?.to_owned()))
                .or_default()
                .add(
                    sequences[row],
                    required(fk_columns[row])?,
                    referenced,
                    rely(relies[row])?,
                )?;
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use connector_sdk::ErrorKind;

    use super::{
        super::information_schema::{
            source_metadata,
            tests::{columns_batch, number_column, tables_batch, text_column},
        },
        *,
    };

    /// A `SHOW PRIMARY KEYS` or `SHOW UNIQUE KEYS` row: table, column,
    /// sequence, constraint, and rely.
    type OwnRow<'a> = (&'a str, &'a str, i64, &'a str, &'a str);

    fn own_rows(rows: &[OwnRow<'_>]) -> RecordBatch {
        let texts = |values: Vec<Option<&str>>| text_column(&values);
        let each = |pick: for<'r> fn(&'r OwnRow<'_>) -> &'r str| {
            texts(rows.iter().map(|row| Some(pick(row))).collect())
        };
        RecordBatch::try_from_iter([
            ("created_on", texts(vec![Some("2026-01-01"); rows.len()])),
            ("database_name", texts(vec![Some("SALES"); rows.len()])),
            ("schema_name", texts(vec![Some("PUBLIC"); rows.len()])),
            ("table_name", each(|row| row.0)),
            ("column_name", each(|row| row.1)),
            (
                "key_sequence",
                number_column(&rows.iter().map(|row| Some(row.2)).collect::<Vec<_>>()),
            ),
            ("constraint_name", each(|row| row.3)),
            ("rely", each(|row| row.4)),
            ("comment", texts(vec![None; rows.len()])),
        ])
        .unwrap()
    }

    /// `SHOW IMPORTED KEYS` rows: table, column, sequence, name, and the
    /// referenced database, schema, table, and column.
    type ImportedRow<'a> = (&'a str, &'a str, i64, &'a str, [Option<&'a str>; 4]);

    fn imported_rows(rows: &[ImportedRow<'_>]) -> RecordBatch {
        let texts = |values: Vec<Option<&str>>| text_column(&values);
        let referenced = |index: usize| texts(rows.iter().map(|row| row.4[index]).collect());
        RecordBatch::try_from_iter([
            ("created_on", texts(vec![Some("2026-01-01"); rows.len()])),
            ("pk_database_name", referenced(0)),
            ("pk_schema_name", referenced(1)),
            ("pk_table_name", referenced(2)),
            ("pk_column_name", referenced(3)),
            ("fk_database_name", texts(vec![Some("SALES"); rows.len()])),
            ("fk_schema_name", texts(vec![Some("PUBLIC"); rows.len()])),
            (
                "fk_table_name",
                texts(rows.iter().map(|row| Some(row.0)).collect()),
            ),
            (
                "fk_column_name",
                texts(rows.iter().map(|row| Some(row.1)).collect()),
            ),
            (
                "key_sequence",
                number_column(&rows.iter().map(|row| Some(row.2)).collect::<Vec<_>>()),
            ),
            (
                "fk_name",
                texts(rows.iter().map(|row| Some(row.3)).collect()),
            ),
            ("pk_name", texts(vec![Some("ORDERS_PK"); rows.len()])),
            ("rely", texts(vec![Some("false"); rows.len()])),
        ])
        .unwrap()
    }

    fn key(table: &str) -> TableKey {
        ("SALES".to_owned(), "PUBLIC".to_owned(), table.to_owned())
    }

    #[test]
    fn the_listings_name_the_schema() {
        assert_eq!(
            keys_sql("SALES", "my\"schema"),
            [
                "SHOW PRIMARY KEYS IN SCHEMA \"SALES\".\"my\"\"schema\"",
                "SHOW UNIQUE KEYS IN SCHEMA \"SALES\".\"my\"\"schema\"",
                "SHOW IMPORTED KEYS IN SCHEMA \"SALES\".\"my\"\"schema\"",
            ]
        );
    }

    #[test]
    fn keys_are_assembled_in_key_order_for_the_read_tables() {
        let mut tables = source_metadata(&[tables_batch()], &[columns_batch()]).unwrap();
        let primary = own_rows(&[
            ("LINES", "LINE", 2, "LINES_PK", "false"),
            ("LINES", "ORDER_ID", 1, "LINES_PK", "false"),
            ("ORDERS", "ID", 1, "ORDERS_PK", "true"),
            ("UNREQUESTED", "ID", 1, "UNREQUESTED_PK", "false"),
        ]);
        let unique = own_rows(&[
            ("ORDERS", "NOTE", 1, "ORDERS_NOTE_UK", "false"),
            ("ORDERS", "ID", 1, "ORDERS_A_UK", "false"),
        ]);
        let imported = imported_rows(&[(
            "LINES",
            "ORDER_ID",
            1,
            "LINES_ORDER_FK",
            [Some("SALES"), Some("PUBLIC"), Some("ORDERS"), Some("ID")],
        )]);
        add_keys(&mut tables, [&[primary], &[unique], &[imported]]).unwrap();
        let orders = &tables[&key("ORDERS")];
        assert_eq!(
            orders.primary_key,
            Some(SnowflakeKey {
                name: "ORDERS_PK".to_owned(),
                columns: vec!["ID".to_owned()],
                rely: true,
            })
        );
        assert_eq!(
            orders
                .unique_keys
                .iter()
                .map(|key| key.name.as_str())
                .collect::<Vec<_>>(),
            ["ORDERS_A_UK", "ORDERS_NOTE_UK"]
        );
        let lines = &tables[&key("LINES")];
        assert_eq!(
            lines.primary_key.as_ref().unwrap().columns,
            ["ORDER_ID", "LINE"]
        );
        assert_eq!(
            lines.foreign_keys,
            [SnowflakeForeignKey {
                name: "LINES_ORDER_FK".to_owned(),
                columns: vec!["ORDER_ID".to_owned()],
                referenced: Some(SnowflakeReferencedTable {
                    database: "SALES".to_owned(),
                    schema: "PUBLIC".to_owned(),
                    table: "ORDERS".to_owned(),
                    columns: vec!["ID".to_owned()],
                }),
                rely: false,
            }]
        );
    }

    #[test]
    fn a_foreign_key_without_a_named_reference_has_no_known_reference() {
        let mut tables = source_metadata(&[tables_batch()], &[columns_batch()]).unwrap();
        let imported = imported_rows(&[
            (
                "LINES",
                "ORDER_ID",
                1,
                "LINES_FK",
                [Some("SALES"), Some("PUBLIC"), Some("ORDERS"), Some("ID")],
            ),
            ("LINES", "LINE", 2, "LINES_FK", [None, None, None, None]),
        ]);
        add_keys(&mut tables, [&[], &[], &[imported]]).unwrap();
        let lines = &tables[&key("LINES")];
        assert_eq!(lines.foreign_keys[0].columns, ["ORDER_ID", "LINE"]);
        assert_eq!(lines.foreign_keys[0].referenced, None);
    }

    #[test]
    fn inconsistent_rows_are_an_unexpected_catalog_result() {
        let two_tables = imported_rows(&[
            (
                "LINES",
                "A",
                1,
                "FK",
                [Some("SALES"), Some("PUBLIC"), Some("ORDERS"), Some("ID")],
            ),
            (
                "LINES",
                "B",
                2,
                "FK",
                [Some("SALES"), Some("PUBLIC"), Some("OTHER"), Some("ID")],
            ),
        ]);
        let repeated = own_rows(&[
            ("LINES", "A", 1, "PK", "false"),
            ("LINES", "B", 1, "PK", "false"),
        ]);
        let bad_rely = own_rows(&[("LINES", "A", 1, "PK", "maybe")]);
        for batches in [
            [&[][..], &[][..], &[two_tables][..]],
            [&[repeated][..], &[][..], &[][..]],
            [&[bad_rely][..], &[][..], &[][..]],
        ] {
            let mut tables = source_metadata(&[tables_batch()], &[]).unwrap();
            let error = add_keys(&mut tables, batches).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Internal);
        }
        let unnamed =
            RecordBatch::try_from_iter([("table_name", text_column(&[Some("LINES")]))]).unwrap();
        let mut tables = source_metadata(&[tables_batch()], &[]).unwrap();
        assert!(add_keys(&mut tables, [&[unnamed], &[], &[]]).is_err());
    }
}
