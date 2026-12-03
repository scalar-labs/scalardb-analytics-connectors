//! Answering the metadata requests from Snowflake's `INFORMATION_SCHEMA`
//! and `SHOW ... KEYS`.
//!
//! - [`type_mapping`]: the Snowflake type mapping.
//! - [`source_metadata`]: the source metadata document, [`SnowflakeTable`],
//!   and the table metadata derived from it.
//! - [`information_schema`]: where databases, schemas, tables, and columns
//!   are read from, its statements and the conversion of their rows.
//! - [`keys`]: where the key columns are read from.
//!
//! A namespace is a database and a schema, and a table is named by its
//! database, schema, and name. A namespace name filter applies to the schema
//! name.
//!
//! The functions here are the seam between the requests and the metadata
//! source: they run the source's statements, one database at a time, and
//! hand the rows to it. A database whose `INFORMATION_SCHEMA` cannot be read,
//! because it is gone or the role lost access after it was listed, is an
//! unreadable range of the lists and leaves its requested tables not found.

mod information_schema;
mod keys;
mod source_metadata;
mod type_mapping;

pub use source_metadata::{
    SnowflakeColumn, SnowflakeForeignKey, SnowflakeKey, SnowflakeReferencedTable, SnowflakeTable,
};

use std::{
    collections::{BTreeMap, BTreeSet},
    time::SystemTime,
};

use connector_sdk::{
    ConnectorError, ErrorKind, Listed, NameFilter, NamespacePath, TableEntry, TableRecord,
    TableReference,
};
use connector_sql::catalog::CatalogReads;

use crate::{SnowflakeConnector, SnowflakeSettings};
use information_schema::TableKey;
use source_metadata::BASE_TABLE;

type Catalog<'a, 'b> = &'a mut CatalogReads<'b, SnowflakeConnector>;

/// The databases the lists cover: the settings' database, or every database
/// the role can see; never the excluded one.
fn listed_databases(
    catalog: Catalog<'_, '_>,
    settings: &SnowflakeSettings,
) -> Result<Vec<String>, ConnectorError> {
    match &settings.database {
        Some(database) if information_schema::is_read_database(database) => {
            Ok(vec![database.clone()])
        }
        Some(_) => Ok(Vec::new()),
        None => information_schema::databases(&catalog.query(information_schema::DATABASES_SQL)?),
    }
}

/// Whether `error` means that a database's `INFORMATION_SCHEMA` cannot be
/// read: Snowflake reports a database that is gone or not authorized as not
/// found, and a revoked privilege as permission denied.
fn unreadable_database(error: &ConnectorError) -> bool {
    matches!(
        error.kind(),
        ErrorKind::NotFound | ErrorKind::PermissionDenied
    )
}

/// The unreadable range of one database.
fn unreadable<T>(database: &str, error: &ConnectorError) -> Listed<T> {
    Listed::Unreadable {
        scope: NamespacePath {
            names: vec![database.to_owned()],
        },
        reason: format!(
            "the database's INFORMATION_SCHEMA could not be read: {}",
            error.safe_message()
        ),
    }
}

/// Lists the schemas the role can see, within the settings' database.
pub(crate) fn namespace_list(
    catalog: Catalog<'_, '_>,
    settings: &SnowflakeSettings,
    filter: &NameFilter,
) -> Result<Vec<Listed<NamespacePath>>, ConnectorError> {
    let mut listed = Vec::new();
    for database in listed_databases(catalog, settings)? {
        match catalog.query(information_schema::namespace_list_sql(&database, filter)) {
            Ok(rows) => listed.extend(
                information_schema::namespaces(&rows)?
                    .into_iter()
                    .map(Listed::Item),
            ),
            Err(error) if unreadable_database(&error) => listed.push(unreadable(&database, &error)),
            Err(error) => return Err(error),
        }
    }
    Ok(listed)
}

/// Lists the tables the role can see, within the settings' database.
pub(crate) fn table_list(
    catalog: Catalog<'_, '_>,
    settings: &SnowflakeSettings,
    namespaces: &NameFilter,
    tables: &NameFilter,
) -> Result<Vec<Listed<TableEntry>>, ConnectorError> {
    let mut listed = Vec::new();
    for database in listed_databases(catalog, settings)? {
        match catalog.query(information_schema::table_list_sql(
            &database, namespaces, tables,
        )) {
            Ok(rows) => listed.extend(
                information_schema::table_entries(&rows)?
                    .into_iter()
                    .map(Listed::Item),
            ),
            Err(error) if unreadable_database(&error) => listed.push(unreadable(&database, &error)),
            Err(error) => return Err(error),
        }
    }
    Ok(listed)
}

/// Reads one record per requested table, in any database; the settings'
/// database narrows only the lists.
///
/// Each database's tables and columns are read with one statement each, and
/// the keys with three `SHOW` commands per schema that holds a requested
/// table. A database or schema that goes away, or that the role loses
/// access to, during the request leaves its tables not found.
pub(crate) fn table_metadata(
    catalog: Catalog<'_, '_>,
    tables: &[TableReference],
) -> Result<Vec<TableRecord<SnowflakeTable>>, ConnectorError> {
    let mut requested: BTreeMap<&str, Vec<[&str; 2]>> = BTreeMap::new();
    for table in tables {
        if let [database, schema, name] = table.names()
            && information_schema::is_read_database(database)
        {
            requested
                .entry(database.as_str())
                .or_default()
                .push([schema.as_str(), name.as_str()]);
        }
    }
    let mut read = BTreeMap::new();
    for (database, requested) in requested {
        let rows = match catalog.query(information_schema::tables_sql(database, &requested)) {
            Ok(rows) => rows,
            Err(error) if unreadable_database(&error) => continue,
            Err(error) => return Err(error),
        };
        let columns = match catalog.query(information_schema::columns_sql(database, &requested)) {
            Ok(columns) => columns,
            Err(error) if unreadable_database(&error) => continue,
            Err(error) => return Err(error),
        };
        let mut database_tables = information_schema::source_metadata(&rows, &columns)?;
        let keyed_schemas: BTreeSet<String> = database_tables
            .values()
            .filter(|table| table.table_type == BASE_TABLE)
            .map(|table| table.schema.clone())
            .collect();
        for schema in keyed_schemas {
            let [primary, unique, imported] = keys::keys_sql(database, &schema);
            let results = [primary, unique, imported]
                .into_iter()
                .map(|sql| catalog.query(sql))
                .collect::<Result<Vec<_>, _>>();
            match results {
                Ok(results) => keys::add_keys(
                    &mut database_tables,
                    [&results[0][..], &results[1][..], &results[2][..]],
                )?,
                // The schema went away after its tables were read.
                Err(error) if unreadable_database(&error) => {
                    database_tables.retain(|(_, table_schema, _), _| *table_schema != schema);
                }
                Err(error) => return Err(error),
            }
        }
        read.extend(database_tables);
    }
    Ok(records(tables, &read, SystemTime::now()))
}

/// One record per requested table, from the tables read.
///
/// A reference that is not a database, a schema, and a table name does not
/// exist. A table `INFORMATION_SCHEMA` does not show is not found:
/// `INFORMATION_SCHEMA` hides what the role holds no privilege on, and the
/// connector does not read the excluded tables.
fn records(
    tables: &[TableReference],
    read: &BTreeMap<TableKey, SnowflakeTable>,
    read_at: SystemTime,
) -> Vec<TableRecord<SnowflakeTable>> {
    tables
        .iter()
        .map(|table| {
            let [database, schema, name] = table.names() else {
                return TableRecord::DoesNotExist {
                    table: table.clone(),
                };
            };
            match read.get(&(database.clone(), schema.clone(), name.clone())) {
                Some(metadata) => TableRecord::Read {
                    metadata: metadata.clone(),
                    read_at,
                },
                None => TableRecord::NotFound {
                    table: table.clone(),
                    reason: "Snowflake's INFORMATION_SCHEMA shows only the tables the role \
                             holds a privilege on, and the connector does not read the \
                             SNOWFLAKE database, INFORMATION_SCHEMA, or temporary tables"
                        .to_owned(),
                },
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(names: &[&str]) -> TableReference {
        TableReference::new(names.iter().map(|name| (*name).to_owned()).collect()).unwrap()
    }

    #[test]
    fn a_table_not_shown_is_not_found_and_a_malformed_reference_does_not_exist() {
        let read = information_schema::source_metadata(
            &[information_schema::tests::tables_batch()],
            &[information_schema::tests::columns_batch()],
        )
        .unwrap();
        let tables = [
            reference(&["SALES", "PUBLIC", "ORDERS"]),
            reference(&["SALES", "PUBLIC", "HIDDEN"]),
            reference(&["SALES", "PUBLIC", "SCRATCH"]),
            reference(&["SALES", "PUBLIC", "orders"]),
            reference(&["PUBLIC", "ORDERS"]),
            reference(&["SALES", "PUBLIC", "ORDERS"]),
        ];
        let records = records(&tables, &read, SystemTime::UNIX_EPOCH);
        assert!(
            matches!(&records[0], TableRecord::Read { metadata, .. } if metadata.name == "ORDERS")
        );
        for record in &records[1..4] {
            assert!(matches!(record, TableRecord::NotFound { .. }), "{record:?}");
        }
        assert!(matches!(records[4], TableRecord::DoesNotExist { .. }));
        assert_eq!(records[5], records[0]);
    }

    #[test]
    fn only_lost_access_makes_a_database_unreadable() {
        for (kind, unreadable) in [
            (ErrorKind::NotFound, true),
            (ErrorKind::PermissionDenied, true),
            (ErrorKind::Connection, false),
            (ErrorKind::InvalidSettings, false),
        ] {
            let error = ConnectorError::new(kind, false, "failed");
            assert_eq!(unreadable_database(&error), unreadable, "{kind:?}");
        }
        let Listed::<NamespacePath>::Unreadable { scope, reason } = unreadable(
            "SALES",
            &ConnectorError::new(ErrorKind::NotFound, false, "gone"),
        ) else {
            panic!("an unreadable range");
        };
        assert_eq!(scope.names, ["SALES"]);
        assert!(reason.ends_with("gone"), "{reason}");
    }
}
