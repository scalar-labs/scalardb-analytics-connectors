//! The Snowflake connector.
//!
//! It reads Snowflake through a virtual warehouse with the ADBC Driver
//! Foundry Snowflake driver. The connector declares what is specific to
//! Snowflake: its connection options and their driver options, its fixed
//! session settings, its `INFORMATION_SCHEMA` reading and type mapping,
//! which offered work Snowflake runs with the same meaning, its SQL
//! spelling, the conversion of the driver's output, and its handling of the
//! driver's errors. The shared ADBC and SQL layers implement the connector
//! lifecycle, planning, and execution from these declarations.

#![forbid(unsafe_code)]

mod catalog;
mod dialect;
mod driver_output;
mod error_handler;
mod options;
mod pushdown;

pub use catalog::{
    SnowflakeColumn, SnowflakeForeignKey, SnowflakeKey, SnowflakeReferencedTable, SnowflakeTable,
};
pub use error_handler::SnowflakeErrorHandler;
pub use pushdown::PlanningFacts;

use std::{sync::Arc, time::Duration};

use adbc_core::{
    error::{Error as AdbcError, Status},
    options::{OptionDatabase, OptionValue as AdbcOptionValue},
};
use analytics_types::AnalyticsType;
use arrow_array::ArrayRef;
use connector_adbc::{
    Adbc, AdbcConnection, AdbcConnector, AdbcQueryCancelHandle, AdbcSession, DriverRequirement,
    DriverVersion, query,
};
use connector_sdk::{
    Access, ConnectionOptions, Connector, ConnectorDescriptor, ConnectorError, ExecutionCancel,
    ExecutionOutput, Listed, LogicalExpression, LogicalPlan, NameFilter, NamespacePath,
    PlanningError, Session, TableEntry, TableMetadata, TableRecord, TableReference,
};
use connector_sql::{
    SqlCatalog, SqlConnector, SqlExecutor, SqlPlanner, SqlRead, catalog::CatalogReads,
};

use options::SnowflakeOptions;

/// The Connector name callers pass when opening a Data Source.
pub const CONNECTOR: &str = "snowflake";

/// The ADBC driver: the ADBC Driver Foundry Snowflake driver, of the
/// release this connector is written against.
const DRIVER: DriverRequirement = DriverRequirement {
    library: "adbc_driver_snowflake",
    minimum: DriverVersion {
        major: 1,
        minor: 16,
        patch: 0,
    },
    below: DriverVersion {
        major: 1,
        minor: 17,
        patch: 0,
    },
};

/// Session settings fixed on each connection, as one statement:
///
/// - `TIMEZONE`: `TIMESTAMP_LTZ` values arrive labelled UTC; their instants
///   do not depend on it;
/// - `QUOTED_IDENTIFIERS_IGNORE_CASE`: a quoted identifier keeps its case,
///   so the quoted names of generated SQL resolve as stored even where the
///   account sets the parameter;
/// - `ABORT_DETACHED_QUERY`: Snowflake stops a query whose client is gone,
///   rather than running it to its end.
///
/// Each ADBC connection of the driver holds one Snowflake session, which
/// keeps them for every later statement. Generated literals depend on
/// none of them.
const FIXED_SESSION_STATEMENT: &str = "ALTER SESSION SET TIMEZONE = 'UTC', \
     QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE, ABORT_DETACHED_QUERY = TRUE";

/// The Snowflake Connector.
pub struct SnowflakeConnector;

/// The Connector's settings of one Snowflake Data Source, from its
/// connection options.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnowflakeSettings {
    /// The one database the namespace and table lists hold, when the
    /// `database` option names one.
    pub database: Option<String>,
}

impl Connector for SnowflakeConnector {
    type Access = Adbc<Self>;
    type Catalog = SqlCatalog<Self>;
    type Planner = SqlPlanner<Self>;
    type Executor = SqlExecutor<Self>;
    type ErrorHandler = SnowflakeErrorHandler;
    type Query = SqlRead;
    type Settings = SnowflakeSettings;

    /// Validates the options and keeps the listing database.
    fn settings(options: &ConnectionOptions) -> Result<SnowflakeSettings, ConnectorError> {
        Ok(SnowflakeSettings {
            database: SnowflakeOptions::parse(options)?.database,
        })
    }

    fn descriptor() -> ConnectorDescriptor {
        ConnectorDescriptor {
            name: CONNECTOR.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            connectors: vec![CONNECTOR.to_owned()],
            options: options::descriptors(),
            access: Self::Access::description(),
        }
    }

    fn convert_column(
        column: &ArrayRef,
        target: &AnalyticsType,
    ) -> Result<ArrayRef, ConnectorError> {
        driver_output::convert_column(column, target)
    }
}

impl AdbcConnector for SnowflakeConnector {
    const DRIVER: DriverRequirement = DRIVER;

    /// Passes the validated options as the driver's options; the connection
    /// timeout limits logging in.
    fn database_options(
        options: ConnectionOptions,
        connection_timeout: Option<Duration>,
    ) -> Result<Vec<(OptionDatabase, AdbcOptionValue)>, ConnectorError> {
        Ok(SnowflakeOptions::parse(&options)?.driver_options(connection_timeout))
    }
}

/// Stops one statement the driver runs.
///
/// The driver cancels a statement only while `ExecuteQuery` waits for it:
/// gosnowflake then asks Snowflake to abort the query. `ExecuteQuery`
/// returns only once the query has finished at Snowflake, so afterwards only
/// its result remains to be downloaded, and the driver answers a cancel with
/// `invalid state`, having no query to stop. The read is stopped all the
/// same: its next pull returns the stop, and releasing its stream stops the
/// result's downloads in flight.
struct QueryCancel(AdbcQueryCancelHandle<SnowflakeConnector>);

impl ExecutionCancel for QueryCancel {
    fn cancel(&self) -> Result<(), ConnectorError> {
        cancel_outcome(self.0.try_cancel())
    }
}

/// How the driver words the `invalid state` of a cancel that finds no query
/// running. A driver that has panicked answers every call with `invalid
/// state` too, under another message.
const NO_ACTIVE_QUERY: &str = "no active query";

/// The outcome of a cancel the driver answered with `result`: `invalid
/// state` saying so means that no query was running at Snowflake.
fn cancel_outcome(result: Result<(), AdbcError>) -> Result<(), ConnectorError> {
    match result {
        Err(error)
            if error.status == Status::InvalidState && error.message.contains(NO_ACTIVE_QUERY) =>
        {
            Ok(())
        }
        result => result.map_err(|error| SnowflakeConnector::classify(error.into())),
    }
}

impl SqlConnector for SnowflakeConnector {
    type Connection = AdbcConnection<Self>;
    type Table = SnowflakeTable;
    type Context = ();
    type PlanningFacts = PlanningFacts;

    fn connection(session: &AdbcSession<Self>) -> AdbcConnection<Self> {
        session.connection().clone()
    }

    /// Runs the statement through the ADBC driver.
    fn query(connection: &AdbcConnection<Self>, sql: String) -> ExecutionOutput {
        let statement = query(connection, sql);
        let cancel = Arc::new(QueryCancel(statement.cancel_handle()));
        ExecutionOutput::new(Box::pin(statement), cancel)
    }

    /// Runs the fixed session settings on the session's connection.
    fn session_context(catalog: &mut CatalogReads<'_, Self>) -> Result<(), ConnectorError> {
        catalog.query(FIXED_SESSION_STATEMENT)?;
        Ok(())
    }

    fn namespace_list(
        catalog: &mut CatalogReads<'_, Self>,
        settings: &SnowflakeSettings,
        filter: &NameFilter,
    ) -> Result<Vec<Listed<NamespacePath>>, ConnectorError> {
        catalog::namespace_list(catalog, settings, filter)
    }

    fn table_list(
        catalog: &mut CatalogReads<'_, Self>,
        settings: &SnowflakeSettings,
        namespaces: &NameFilter,
        tables: &NameFilter,
    ) -> Result<Vec<Listed<TableEntry>>, ConnectorError> {
        catalog::table_list(catalog, settings, namespaces, tables)
    }

    fn table_metadata(
        catalog: &mut CatalogReads<'_, Self>,
        tables: &[TableReference],
        _context: &(),
    ) -> Result<Vec<TableRecord<SnowflakeTable>>, ConnectorError> {
        catalog::table_metadata(catalog, tables)
    }

    fn derive_table_metadata(
        table: &SnowflakeTable,
        _settings: &SnowflakeSettings,
    ) -> TableMetadata {
        table.to_table_metadata()
    }

    fn planning_facts(
        session: &Session<Self>,
        offered_plan: &LogicalPlan,
    ) -> Result<(TableReference, PlanningFacts), PlanningError> {
        pushdown::planning_facts(session, offered_plan)
    }

    fn runs_remotely(expression: &LogicalExpression, facts: &PlanningFacts) -> bool {
        pushdown::runs_remotely(expression, facts)
    }
}

#[cfg(test)]
mod tests {
    use connector_sdk::ErrorKind;

    use super::*;

    #[test]
    fn a_cancel_that_finds_no_running_query_succeeds() {
        let no_query = AdbcError::with_message_and_status(
            "AdbcStatementCancel: no active query to cancel",
            Status::InvalidState,
        );
        assert!(cancel_outcome(Err(no_query)).is_ok());
        assert!(cancel_outcome(Ok(())).is_ok());
    }

    #[test]
    fn other_cancel_failures_are_classified() {
        let failed =
            AdbcError::with_message_and_status("query state is poisoned", Status::Internal);
        let error = cancel_outcome(Err(failed)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Internal);
        let poisoned = AdbcError::with_message_and_status(
            "AdbcStatementCancel: Go panicked, driver is in unknown state",
            Status::InvalidState,
        );
        assert!(cancel_outcome(Err(poisoned)).is_err());
    }

    #[test]
    fn the_session_settings_fix_the_time_zone_identifier_case_and_detached_queries() {
        for setting in [
            "TIMEZONE = 'UTC'",
            "QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE",
            "ABORT_DETACHED_QUERY = TRUE",
        ] {
            assert!(FIXED_SESSION_STATEMENT.contains(setting), "{setting}");
        }
        assert!(FIXED_SESSION_STATEMENT.starts_with("ALTER SESSION SET "));
    }

    #[test]
    fn the_settings_keep_the_listing_database() {
        let options = ConnectionOptions::parse(
            &SnowflakeConnector::descriptor(),
            [
                ("account", "myorg-myaccount"),
                ("user", "ANALYTICS"),
                ("token", "token-secret"),
                ("database", "SALES"),
            ]
            .map(|(key, value)| {
                (
                    key.to_owned(),
                    connector_sdk::SecretString::new(value.to_owned()),
                )
            }),
        )
        .unwrap();
        assert_eq!(
            SnowflakeConnector::settings(&options).unwrap(),
            SnowflakeSettings {
                database: Some("SALES".to_owned())
            }
        );
    }
}
