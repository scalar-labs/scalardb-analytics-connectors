//! The connector conformance suite against a Snowflake account.
//!
//! No container or emulator runs Snowflake, so the suite needs an account
//! named by the environment ([`account`]): without it the test is skipped,
//! saying which variables are missing. The fixture creates two schemas with
//! a unique suffix and loads its tables there. They are in the pre-made
//! database `SNOWFLAKE_TEST_DATABASE` if it is set, and the fixture drops
//! both schemas when the test ends; otherwise they are in a database with a
//! unique name that the fixture creates and drops. Either way, it drops them
//! whether the test passes or not.
//!
//! The driver is a Go library, whose runtime reads the process environment
//! once, when it is loaded. The test therefore runs the suite in a child
//! process whose `HTTPS_PROXY` names the fixture's proxy ([`proxy`]),
//! through which the connector reaches Snowflake and the fixture breaks its
//! connections, and which sets `SNOWFLAKE_DISABLE_PLATFORM_DETECTION` so that
//! gosnowflake does not probe the cloud providers' metadata endpoints.
//!
//! The suite reports nothing per stop case, so the fixture writes each stop
//! case it can tell from the suite's calls to standard error, with how many
//! of the run's queries the query history shows running when the case
//! breaks its connections and when it first checks that the source is idle.

mod account;
mod metadata;
mod proxy;
mod reads;

use std::{
    net::{Ipv4Addr, TcpListener},
    path::PathBuf,
    process::Command,
    sync::{Mutex, PoisonError},
    time::Instant,
};

use connector_sdk::{
    LibrarySettings, SecretString, TableReference,
    conformance::{
        self, DriftCase, ErrorCase, Fixture, Interruption, MetadataCase, ReadCase,
        plan::{ReadPlan, decimal},
    },
};
use connector_snowflake::{CONNECTOR, SnowflakeConnector};
use substrait::proto::Plan;

use account::{Account, Credential};
use proxy::Proxy;

/// The name of this test, which the child process runs alone.
const TEST: &str = "the_snowflake_connector_meets_the_contract";

/// Set in the child process to the port its proxy listens on.
const PROXY_PORT: &str = "SNOWFLAKE_CONFORMANCE_PROXY_PORT";

#[test]
fn the_snowflake_connector_meets_the_contract() {
    let account = match Account::from_env() {
        Ok(account) => account,
        Err(missing) => {
            eprintln!(
                "skipped: the conformance suite needs a Snowflake account; set {}",
                missing.join("; ")
            );
            return;
        }
    };
    let Some(port) = std::env::var(PROXY_PORT)
        .ok()
        .and_then(|port| port.parse().ok())
    else {
        run_in_child();
        return;
    };
    let proxy = Proxy::start(account.runtime(), port);
    let fixture = SnowflakeFixture::new(account, proxy);
    conformance::run(&fixture);
}

/// Runs this test again in a child process whose driver reaches Snowflake
/// through a proxy on a free local port.
fn run_in_child() {
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .and_then(|listener| listener.local_addr())
        .expect("a local port is free")
        .port();
    let proxy = format!("http://127.0.0.1:{port}");
    let status = Command::new(std::env::current_exe().expect("the test binary is known"))
        .args(["--exact", TEST, "--nocapture"])
        .env(PROXY_PORT, port.to_string())
        .env("HTTPS_PROXY", &proxy)
        .env("https_proxy", &proxy)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", "true")
        .status()
        .expect("the test binary runs");
    assert!(status.success(), "the conformance suite failed");
}

/// The fixture: the account, the proxy the connector reaches it through,
/// and the names of the schemas it creates.
pub struct SnowflakeFixture {
    account: Account,
    proxy: Proxy,
    /// The schema most objects are in, unique to this run.
    schema: String,
    /// A second schema, for reads across namespaces.
    other_schema: String,
    /// The stop case running, for the fixture's reports.
    stop_case: Mutex<StopCase>,
}

/// The stop case the suite runs, as the fixture tells it from the suite's
/// calls: `conformance::stop` reads the waiting read for a cancelled pull,
/// an expired read, and a broken connection, in that order, and the long
/// read for a released stream between the second and the third.
#[derive(Default)]
struct StopCase {
    waiting_reads: usize,
    name: &'static str,
    started: Option<Instant>,
    /// Whether the case reported its first check that the source is idle.
    checked: bool,
}

impl StopCase {
    fn start(&mut self, name: &'static str) {
        self.name = name;
        self.started = Some(Instant::now());
        self.checked = false;
        eprintln!("stop case {name}: starts");
    }

    fn elapsed(&self) -> std::time::Duration {
        self.started
            .map(|started| started.elapsed())
            .unwrap_or_default()
    }
}

impl SnowflakeFixture {
    fn new(account: Account, proxy: Proxy) -> Self {
        let schema = format!("CONFORMANCE_{}", account::unique_suffix());
        let other_schema = format!("{schema}_OTHER");
        Self {
            account,
            proxy,
            schema,
            other_schema,
            stop_case: Mutex::default(),
        }
    }

    fn stop_case(&self) -> std::sync::MutexGuard<'_, StopCase> {
        self.stop_case
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// A table in `schema` of the fixture's database.
    pub fn reference(&self, schema: &str, name: &str) -> TableReference {
        TableReference::new(vec![
            self.account.database.clone(),
            schema.to_owned(),
            name.to_owned(),
        ])
        .unwrap()
    }

    /// The names of a table in the fixture's schema, for a read plan.
    pub fn table(&self, name: &str) -> [String; 3] {
        [
            self.account.database.clone(),
            self.schema.clone(),
            name.to_owned(),
        ]
    }

    /// The SQL name of `schema` in the fixture's database.
    fn qualified(&self, schema: &str) -> String {
        format!(
            "\"{}\".\"{schema}\"",
            self.account.database.replace('"', "\"\"")
        )
    }

    /// Runs `sql` with `${schema}` and `${other}` naming the fixture's
    /// schemas.
    pub fn sql(&self, sql: &str) {
        self.account.sql(
            &sql.replace("${schema}", &self.qualified(&self.schema))
                .replace("${other}", &self.qualified(&self.other_schema)),
        );
    }

    /// The connector's options with the fixture's credential.
    pub fn credential_options(&self) -> Vec<(String, SecretString)> {
        self.account
            .options_with(&self.account.credential, self.account.warehouse.as_deref())
    }

    /// The connector's options with a password Snowflake rejects, whatever
    /// the fixture's own credential is.
    pub fn rejected_options(&self) -> Vec<(String, SecretString)> {
        self.account.options_with(
            &Credential::Password("conformance-rejected-secret".to_owned()),
            self.account.warehouse.as_deref(),
        )
    }

    /// The connector's options with the fixture's credential and a warehouse
    /// that does not exist.
    pub fn missing_warehouse_options(&self) -> Vec<(String, SecretString)> {
        self.account.options_with(
            &self.account.credential,
            Some(&format!("{}_NO_SUCH_WAREHOUSE", self.schema)),
        )
    }

    /// Drops the fixture's objects: its database if it created it, or else
    /// its schemas, once the network the proxy broke is back.
    fn drop_objects(&self) {
        self.proxy.await_network();
        if self.account.creates_database {
            let _ = self.account.try_sql(&format!(
                "DROP DATABASE IF EXISTS \"{}\" CASCADE",
                self.account.database.replace('"', "\"\"")
            ));
            return;
        }
        for schema in [&self.schema, &self.other_schema] {
            let _ = self.account.try_sql(&format!(
                "DROP SCHEMA IF EXISTS {} CASCADE",
                self.qualified(schema)
            ));
        }
    }
}

/// Drops the fixture's objects, also when the suite fails.
impl Drop for SnowflakeFixture {
    fn drop(&mut self) {
        self.drop_objects();
    }
}

impl Fixture for SnowflakeFixture {
    type Connector = SnowflakeConnector;
    type MetadataBlock = ();

    fn connector_name(&self) -> &str {
        CONNECTOR
    }

    fn library_settings(&self) -> LibrarySettings {
        let directory = std::env::var_os("ADBC_DRIVER_DIRECTORY")
            .expect("ADBC_DRIVER_DIRECTORY locates the ADBC drivers; run inside `nix develop`");
        LibrarySettings {
            adbc_driver_directory: Some(PathBuf::from(directory)),
            odbc_driver_directory: None,
        }
    }

    fn options(&self) -> Vec<(String, SecretString)> {
        self.credential_options()
    }

    /// Creates the database or replaces the schemas, and loads `setup.sql`,
    /// one statement at a time, since the driver runs one statement per
    /// request.
    fn prepare(&self) {
        if self.account.creates_database {
            self.account.sql(&format!(
                "CREATE DATABASE \"{}\"",
                self.account.database.replace('"', "\"\"")
            ));
        } else {
            self.drop_objects();
        }
        for statement in include_str!("setup.sql").split(";\n") {
            let statement: String = statement
                .lines()
                .filter(|line| !line.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n");
            if !statement.trim().is_empty() {
                self.sql(&statement);
            }
        }
    }

    fn metadata_cases(&self) -> Vec<MetadataCase> {
        metadata::cases(self)
    }

    fn read_cases(&self) -> Vec<ReadCase> {
        reads::read_cases(self)
    }

    fn drift_cases(&self) -> Vec<DriftCase<'_>> {
        reads::drift_cases(self)
    }

    fn error_cases(&self) -> Vec<ErrorCase> {
        reads::error_cases(self)
    }

    /// A view that counts the rows `GENERATOR` produces for ten minutes and
    /// returns nothing before it ends.
    fn waiting_read(&self) -> Plan {
        let mut stop_case = self.stop_case();
        stop_case.waiting_reads += 1;
        let name = match stop_case.waiting_reads {
            1 => "cancelled pull",
            2 => "expired read",
            3 => "broken connection",
            _ => "unknown waiting read",
        };
        stop_case.start(name);
        drop(stop_case);
        ReadPlan::new(
            self.table("SLOW").each_ref().map(String::as_str),
            vec![("N", decimal(18, 0, true))],
        )
        .build()
    }

    /// A view of fifty million generated rows. Snowflake returns no row
    /// before a query ends, so the first batch arrives once the warehouse
    /// has produced them all, and the rest remain to be downloaded.
    fn long_read(&self) -> Plan {
        self.stop_case().start("released stream");
        ReadPlan::new(
            self.table("ENDLESS").each_ref().map(String::as_str),
            vec![("N", decimal(19, 0, true))],
        )
        .build()
    }

    /// `INFORMATION_SCHEMA` takes no locks that a reader could wait for, so
    /// nothing makes the connector's metadata reads wait.
    fn block_metadata(&self) -> Option<(TableReference, ())> {
        None
    }

    /// No query of the user that names the fixture's schema is queued,
    /// running, or waiting for the warehouse, by the query history.
    fn source_is_idle(&self) -> bool {
        let running = self.account.running_queries(&self.schema);
        let mut stop_case = self.stop_case();
        if !stop_case.checked || running == 0 {
            eprintln!(
                "stop case {}: {running} queries running at {:?}",
                stop_case.name,
                stop_case.elapsed()
            );
            stop_case.checked = true;
        }
        running == 0
    }

    fn known_interruption_deviations(&self) -> Vec<(Interruption, &'static str)> {
        Vec::new()
    }

    /// Breaks the connections and keeps the network down for longer than
    /// gosnowflake's retries ([`proxy`]), first reporting how many of the
    /// run's queries are running, which shows whether the read's statement
    /// had reached Snowflake.
    fn break_connections(&self) {
        let running = self.account.running_queries(&self.schema);
        let stop_case = self.stop_case();
        eprintln!(
            "stop case {}: {running} queries running at {:?}; breaking the connections",
            stop_case.name,
            stop_case.elapsed()
        );
        drop(stop_case);
        self.proxy.break_connections();
    }
}
