//! The Snowflake account the suite runs against, from environment
//! variables, and the fixture's administrative access to it.
//!
//! The fixture prepares and changes its objects through the same ADBC
//! driver the connector loads, on a connection of its own, and observes the
//! queries running for its user through `INFORMATION_SCHEMA`'s query history,
//! which is current, unlike `ACCOUNT_USAGE`. It uses the connector's
//! credentials, so the user's role needs `USAGE` on the warehouse, and
//! either `CREATE DATABASE` on the account or `USAGE` and `CREATE SCHEMA` on
//! a pre-made database.

use std::{
    path::PathBuf,
    sync::{Mutex, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use adbc_core::{
    Connection, Database, Driver, Statement,
    options::{AdbcVersion, OptionDatabase, OptionValue},
};
use adbc_driver_manager::{ManagedConnection, ManagedDriver};
use arrow_array::{Array, Decimal128Array};
use connector_sdk::SecretString;
use tokio::runtime::Runtime;

/// The variables that name the account; a credential is one of
/// `SNOWFLAKE_TEST_PASSWORD`, `SNOWFLAKE_TEST_TOKEN`, or
/// `SNOWFLAKE_TEST_PRIVATE_KEY` (an unencrypted PKCS#8 RSA key in PEM).
/// `SNOWFLAKE_TEST_WAREHOUSE` and `SNOWFLAKE_TEST_ROLE` are optional, the
/// user's defaults otherwise, and so is `SNOWFLAKE_TEST_DATABASE`.
const TARGET_VARIABLES: [&str; 2] = ["SNOWFLAKE_TEST_ACCOUNT", "SNOWFLAKE_TEST_USER"];

/// How the fixture authenticates, the same way as the connector.
pub enum Credential {
    Password(String),
    Token(String),
    PrivateKey(String),
}

/// The account, its warehouse, and the database the fixture creates its
/// schemas in.
pub struct Account {
    pub account: String,
    pub user: String,
    /// The warehouse the sessions use; the user's default when `None`.
    pub warehouse: Option<String>,
    /// `SNOWFLAKE_TEST_DATABASE`, or a database with a unique name that the
    /// fixture creates and drops.
    pub database: String,
    /// Whether the fixture creates `database` rather than finding it.
    pub creates_database: bool,
    pub role: Option<String>,
    pub credential: Credential,
    runtime: Runtime,
    /// The fixture's own connection, opened on first use.
    connection: Mutex<Option<ManagedConnection>>,
}

impl Account {
    /// The account the environment names, or the names of the variables
    /// that are missing.
    pub fn from_env() -> Result<Self, Vec<&'static str>> {
        let variable = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        let mut missing: Vec<&'static str> = TARGET_VARIABLES
            .into_iter()
            .filter(|name| variable(name).is_none())
            .collect();
        let credential = match (
            variable("SNOWFLAKE_TEST_PASSWORD"),
            variable("SNOWFLAKE_TEST_TOKEN"),
            variable("SNOWFLAKE_TEST_PRIVATE_KEY"),
        ) {
            (Some(password), None, None) => Some(Credential::Password(password)),
            (None, Some(token), None) => Some(Credential::Token(token)),
            (None, None, Some(key)) => Some(Credential::PrivateKey(key)),
            _ => {
                missing.push(
                    "exactly one of SNOWFLAKE_TEST_PASSWORD, SNOWFLAKE_TEST_TOKEN, or \
                     SNOWFLAKE_TEST_PRIVATE_KEY",
                );
                None
            }
        };
        let (Some(credential), true) = (credential, missing.is_empty()) else {
            return Err(missing);
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_io()
            .enable_time()
            .build()
            .expect("the fixture's runtime starts");
        let given_database = variable("SNOWFLAKE_TEST_DATABASE");
        Ok(Self {
            account: variable(TARGET_VARIABLES[0]).unwrap(),
            user: variable(TARGET_VARIABLES[1]).unwrap(),
            warehouse: variable("SNOWFLAKE_TEST_WAREHOUSE"),
            creates_database: given_database.is_none(),
            database: given_database.unwrap_or_else(|| format!("CONFORMANCE_{}", unique_suffix())),
            role: variable("SNOWFLAKE_TEST_ROLE"),
            credential,
            runtime,
            connection: Mutex::new(None),
        })
    }

    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// The connector's options for the account with `credential` and
    /// `warehouse`, listing only the fixture's database.
    pub fn options_with(
        &self,
        credential: &Credential,
        warehouse: Option<&str>,
    ) -> Vec<(String, SecretString)> {
        let mut options = vec![
            ("account", self.account.clone()),
            ("user", self.user.clone()),
            ("database", self.database.clone()),
        ];
        options.extend(warehouse.map(|warehouse| ("warehouse", warehouse.to_owned())));
        options.extend(self.role.clone().map(|role| ("role", role)));
        match credential {
            Credential::Password(password) => options.push(("password", password.clone())),
            Credential::Token(token) => options.push(("token", token.clone())),
            Credential::PrivateKey(key) => options.push(("private_key", key.clone())),
        }
        options
            .into_iter()
            .map(|(key, value)| (key.to_owned(), SecretString::new(value)))
            .collect()
    }

    /// Opens the fixture's connection through the driver in the ADBC driver
    /// directory, with the driver's own option names.
    ///
    /// It reaches Snowflake through the same proxy as the connector, so a
    /// broken connection breaks it too, and its requests fail while the
    /// network stays down ([`crate::proxy`]); the fixture makes none then.
    fn connect(&self) -> ManagedConnection {
        let directory = PathBuf::from(
            std::env::var_os("ADBC_DRIVER_DIRECTORY")
                .expect("ADBC_DRIVER_DIRECTORY locates the ADBC drivers; run inside `nix develop`"),
        );
        let library = if cfg!(target_os = "macos") {
            "libadbc_driver_snowflake.dylib"
        } else {
            "libadbc_driver_snowflake.so"
        };
        let mut driver = ManagedDriver::load_dynamic_from_filename(
            directory.join(library),
            None,
            AdbcVersion::V110,
        )
        .expect("the Snowflake driver loads");
        let option = |key: &str, value: &str| {
            (
                OptionDatabase::Other(key.to_owned()),
                OptionValue::String(value.to_owned()),
            )
        };
        let mut options = vec![
            option("adbc.snowflake.sql.account", &self.account),
            (
                OptionDatabase::Username,
                OptionValue::String(self.user.clone()),
            ),
            option("adbc.snowflake.sql.client_option.disable_telemetry", "true"),
        ];
        options.extend(
            self.warehouse
                .as_deref()
                .map(|warehouse| option("adbc.snowflake.sql.warehouse", warehouse)),
        );
        options.extend(
            self.role
                .as_deref()
                .map(|role| option("adbc.snowflake.sql.role", role)),
        );
        match &self.credential {
            Credential::Password(password) => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_snowflake"));
                options.push((
                    OptionDatabase::Password,
                    OptionValue::String(password.clone()),
                ));
            }
            Credential::Token(token) => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_pat"));
                options.push(option("adbc.snowflake.sql.client_option.auth_token", token));
            }
            Credential::PrivateKey(key) => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_jwt"));
                options.push(option(
                    "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value",
                    key,
                ));
            }
        }
        let database = driver
            .new_database_with_opts(options)
            .unwrap_or_else(|error| panic!("the fixture's database opens: {}", error.message));
        database
            .new_connection()
            .unwrap_or_else(|error| panic!("the fixture connects: {}", error.message))
    }

    /// Runs one SQL statement to its end, panicking when it fails.
    pub fn sql(&self, statement: &str) {
        self.try_sql(statement)
            .unwrap_or_else(|error| panic!("{error}\n{statement}"));
    }

    /// Runs one SQL statement to its end and returns its result's first
    /// column as integers, or Snowflake's error.
    pub fn try_sql(&self, statement: &str) -> Result<Vec<Option<i128>>, String> {
        let mut connection = self
            .connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let connection = connection.get_or_insert_with(|| self.connect());
        let mut prepared = connection
            .new_statement()
            .map_err(|error| error.message.clone())?;
        prepared
            .set_sql_query(statement)
            .map_err(|error| error.message.clone())?;
        let reader = prepared.execute().map_err(|error| error.message.clone())?;
        let mut values = Vec::new();
        for batch in reader {
            let batch = batch.map_err(|error| error.to_string())?;
            if let Some(numbers) = batch
                .columns()
                .first()
                .and_then(|column| column.as_any().downcast_ref::<Decimal128Array>())
            {
                values.extend(
                    (0..numbers.len()).map(|row| numbers.is_valid(row).then(|| numbers.value(row))),
                );
            }
        }
        Ok(values)
    }

    /// How many of the user's queries are queued, running, or waiting for
    /// the warehouse to resume whose text contains `marker`, as the query
    /// history shows them; the history query itself is not counted.
    pub fn running_queries(&self, marker: &str) -> usize {
        let counted = self
            .try_sql(&format!(
                "SELECT COUNT(*) FROM TABLE(\"{}\".INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(\
                 RESULT_LIMIT => 1000)) \
                 WHERE EXECUTION_STATUS IN ('RUNNING', 'QUEUED', 'RESUMING_WAREHOUSE', 'BLOCKED') \
                 AND CONTAINS(QUERY_TEXT, '{}') \
                 AND NOT CONTAINS(QUERY_TEXT, 'QUERY_HISTORY_BY_USER')",
                self.database.replace('"', "\"\""),
                marker.replace('\'', "''")
            ))
            .expect("the query history is readable");
        counted
            .first()
            .copied()
            .flatten()
            .and_then(|count| usize::try_from(count).ok())
            .unwrap_or_default()
    }
}

/// A suffix unique to this run: the time in nanoseconds and the process.
pub fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{:X}_{}", nanos, std::process::id())
}
