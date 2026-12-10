//! The connector conformance suite against a Databricks workspace.
//!
//! No container runs Databricks SQL, so the suite needs a workspace with a
//! SQL warehouse, named by the environment ([`workspace`]): without it the
//! test is skipped, saying which variables are missing. The fixture creates
//! two schemas with a unique suffix in the pre-made catalog
//! `DATABRICKS_TEST_CATALOG`, loads its tables there, and drops both schemas
//! when the test ends, whether it passes or not, after cancelling any query
//! of the connector still running.
//!
//! A stop case that does not end within [`STOP_CASE_LIMIT`] fails the test
//! at once, naming the case and the step it waited in, so that a read that
//! cannot be stopped fails the run instead of stalling it.
//!
//! The driver is a Go library, whose runtime reads the process environment
//! once, when it is loaded. The test therefore runs the suite in a child
//! process whose `HTTPS_PROXY` names the fixture's proxy ([`proxy`]), through
//! which the connector reaches the workspace and the fixture breaks its
//! connections.

mod metadata;
mod proxy;
mod reads;
mod workspace;

use std::{
    net::{Ipv4Addr, TcpListener},
    panic::{self, AssertUnwindSafe},
    path::PathBuf,
    process::Command,
    sync::{Condvar, Mutex, PoisonError},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use connector_databricks::{CONNECTOR, DatabricksConnector};
use connector_sdk::{
    LibrarySettings, SecretString, TableReference,
    conformance::{
        self, DriftCase, ErrorCase, Fixture, Interruption, MetadataCase, ReadCase,
        plan::{ReadPlan, i64},
    },
};
use substrait::proto::Plan;

use proxy::Proxy;
use workspace::{Credential, HISTORY_DELAY, Workspace};

/// The name of this test, which the child process runs alone.
const TEST: &str = "the_databricks_connector_meets_the_contract";

/// Set in the child process to the port its proxy listens on.
const PROXY_PORT: &str = "DATABRICKS_CONFORMANCE_PROXY_PORT";

/// How long one stop case may take: opening its session, planning and
/// starting its read, stopping it, waiting up to the suite's bound for the
/// source query to end, and the session's next request take well under a
/// minute against a running warehouse.
const STOP_CASE_LIMIT: Duration = Duration::from_secs(120);

/// The stop cases that read [`Fixture::waiting_read`], in the order the
/// suite runs them; the fixture names a case by how many of these reads
/// were asked for before it.
const STOP_CASES: [&str; 3] = ["CancelledPull", "ExpiredRead", "BrokenConnection"];

#[test]
fn the_databricks_connector_meets_the_contract() {
    let workspace = match Workspace::from_env() {
        Ok(workspace) => workspace,
        Err(missing) => {
            eprintln!(
                "skipped: the conformance suite needs a Databricks workspace; set {}",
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
    let proxy = Proxy::start(workspace.runtime(), port);
    let fixture = DatabricksFixture::new(workspace, proxy);
    thread::scope(|scope| {
        scope.spawn(|| fixture.watch_stop_cases());
        let _watching = StopWatching(&fixture);
        conformance::run(&fixture);
    });
}

/// Ends the watch of the stop cases when the suite returns or panics.
struct StopWatching<'a>(&'a DatabricksFixture);

impl Drop for StopWatching<'_> {
    fn drop(&mut self) {
        let mut watch = self.0.watch.lock().unwrap_or_else(PoisonError::into_inner);
        watch.ended = true;
        self.0.watch_changed.notify_all();
    }
}

/// Runs this test again in a child process whose driver reaches the
/// workspace through a proxy on a free local port.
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
        .status()
        .expect("the test binary runs");
    assert!(status.success(), "the conformance suite failed");
}

/// The fixture: the workspace, the proxy the connector reaches it through,
/// and the names of the schemas it creates.
pub struct DatabricksFixture {
    workspace: Workspace,
    proxy: Proxy,
    /// The schema most objects are in, unique to this run.
    schema: String,
    /// A second schema, for reads across namespaces.
    other_schema: String,
    /// The stop case running, if any, for the watch that limits it.
    watch: Mutex<StopCaseWatch>,
    watch_changed: Condvar,
}

/// The stop case the suite is running and the step it is at.
#[derive(Default)]
struct StopCaseWatch {
    /// How many stop cases have started.
    started: usize,
    /// The running case's name, when it started, and what it waits for.
    case: Option<(&'static str, Instant, &'static str)>,
    /// Set once the suite has returned or panicked.
    ended: bool,
}

impl DatabricksFixture {
    fn new(workspace: Workspace, proxy: Proxy) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let schema = format!("conformance_{:x}_{}", nanos, std::process::id());
        let other_schema = format!("{schema}_other");
        Self {
            workspace,
            proxy,
            schema,
            other_schema,
            watch: Mutex::new(StopCaseWatch::default()),
            watch_changed: Condvar::new(),
        }
    }

    /// Starts limiting the next stop case.
    fn start_stop_case(&self) {
        let mut watch = self.watch.lock().unwrap_or_else(PoisonError::into_inner);
        let name = STOP_CASES
            .get(watch.started)
            .copied()
            .unwrap_or("a stop case");
        watch.started += 1;
        watch.case = Some((name, Instant::now(), "the read: its pull, cancel, or close"));
        self.watch_changed.notify_all();
    }

    /// Records what the running stop case waits for.
    fn stop_case_step(&self, step: &'static str) {
        let mut watch = self.watch.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, _, current)) = &mut watch.case {
            *current = step;
        }
    }

    /// Fails the test, after cleaning up, once a stop case runs longer than
    /// [`STOP_CASE_LIMIT`]; returns when the suite has ended.
    ///
    /// A hung read holds the suite's thread, so the test cannot unwind:
    /// the watch cancels the connector's queries, drops the schemas, and ends
    /// the process itself.
    fn watch_stop_cases(&self) {
        let mut watch = self.watch.lock().unwrap_or_else(PoisonError::into_inner);
        while !watch.ended {
            if let Some((name, started, step)) = watch.case
                && started.elapsed() >= STOP_CASE_LIMIT
            {
                drop(watch);
                eprintln!(
                    "{name}: the stop case did not end within {STOP_CASE_LIMIT:?}; it was \
                     waiting for {step}. Cancelling the run's queries, dropping its schemas, \
                     and failing the test."
                );
                self.clean_up();
                std::process::exit(1);
            }
            watch = self
                .watch_changed
                .wait_timeout(watch, Duration::from_secs(1))
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Cancels the connector's queries still running and drops the schemas,
    /// containing any failure, since it runs when the test fails.
    fn clean_up(&self) {
        let cancelled = panic::catch_unwind(AssertUnwindSafe(|| {
            for statement in self.workspace.unfinished_queries() {
                eprintln!("cancelling the connector's query {statement}, still running");
                let _ = panic::catch_unwind(AssertUnwindSafe(|| {
                    self.workspace.cancel(&statement);
                }));
            }
        }));
        if cancelled.is_err() {
            eprintln!("the connector's running queries could not be listed or cancelled");
        }
        if panic::catch_unwind(AssertUnwindSafe(|| self.drop_schemas())).is_err() {
            eprintln!(
                "the schemas {} and {} could not be dropped",
                self.schema, self.other_schema
            );
        }
    }

    /// Checks that the query history shows a running query of the
    /// principal and that it ends once cancelled, as the stop checks rely
    /// on: a query of the waiting read, submitted by the fixture.
    fn check_query_history(&self) {
        let statement = self.workspace.submit(&format!(
            "SELECT * FROM {}.slow",
            self.qualified(&self.schema)
        ));
        let listed = self.await_queries(|running| running.contains(&statement));
        self.workspace.cancel(&statement);
        assert!(
            listed,
            "the query history does not list the running statement {statement} within \
             {HISTORY_DELAY:?}, so it cannot show whether the connector's queries stop"
        );
        assert!(
            self.await_queries(|running| !running.contains(&statement)),
            "the query history still lists the cancelled statement {statement} as running \
             after {HISTORY_DELAY:?}"
        );
    }

    /// Whether the unfinished queries come to satisfy `condition` within
    /// [`HISTORY_DELAY`].
    fn await_queries(&self, condition: impl Fn(&[String]) -> bool) -> bool {
        let deadline = Instant::now() + HISTORY_DELAY;
        loop {
            if condition(&self.workspace.unfinished_queries()) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_secs(1));
        }
    }

    /// A table in `schema` of the fixture's catalog.
    pub fn reference(&self, schema: &str, name: &str) -> TableReference {
        TableReference::new(vec![
            self.workspace.catalog.clone(),
            schema.to_owned(),
            name.to_owned(),
        ])
        .unwrap()
    }

    /// The names of a table in the fixture's schema, for a read plan.
    pub fn table(&self, name: &str) -> [String; 3] {
        [
            self.workspace.catalog.clone(),
            self.schema.clone(),
            name.to_owned(),
        ]
    }

    /// The SQL name of `schema` in the fixture's catalog.
    fn qualified(&self, schema: &str) -> String {
        format!("`{}`.`{schema}`", self.workspace.catalog.replace('`', "``"))
    }

    /// Runs `sql` with `${schema}` and `${other}` naming the fixture's
    /// schemas.
    pub fn sql(&self, sql: &str) {
        self.workspace.sql(
            &sql.replace("${schema}", &self.qualified(&self.schema))
                .replace("${other}", &self.qualified(&self.other_schema)),
        );
    }

    /// The connector's options with the fixture's credential.
    pub fn credential_options(&self) -> Vec<(String, SecretString)> {
        self.workspace.options_with(&self.workspace.credential)
    }

    /// The connector's options with the fixture's credential made wrong: a
    /// token or OAuth secret the workspace rejects.
    pub fn rejected_options(&self) -> Vec<(String, SecretString)> {
        let wrong = match &self.workspace.credential {
            Credential::AccessToken(_) => {
                Credential::AccessToken("dapi-conformance-rejected-secret".to_owned())
            }
            Credential::OAuth { client_id, .. } => Credential::OAuth {
                client_id: client_id.clone(),
                client_secret: "conformance-rejected-secret".to_owned(),
            },
        };
        self.workspace.options_with(&wrong)
    }

    fn drop_schemas(&self) {
        for schema in [&self.schema, &self.other_schema] {
            let _ = self.workspace.try_sql(&format!(
                "DROP SCHEMA IF EXISTS {} CASCADE",
                self.qualified(schema)
            ));
        }
    }
}

/// Cancels the connector's queries still running and drops the fixture's
/// schemas, also when the suite fails.
impl Drop for DatabricksFixture {
    fn drop(&mut self) {
        self.clean_up();
    }
}

impl Fixture for DatabricksFixture {
    type Connector = DatabricksConnector;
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

    /// Replaces the schemas and loads `setup.sql`, one statement at a time,
    /// since the Statement Execution API runs one per request.
    fn prepare(&self) {
        self.drop_schemas();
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
        self.check_query_history();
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

    /// A view that counts a hundred billion generated rows in one task,
    /// which takes minutes, and returns nothing before it ends.
    fn waiting_read(&self) -> Plan {
        self.start_stop_case();
        ReadPlan::new(
            self.table("slow").each_ref().map(String::as_str),
            vec![("n", i64(false))],
        )
        .build()
    }

    /// The driver returns no row of a statement before the warehouse has
    /// finished it: it waits for the statement to reach `FINISHED_STATE`
    /// before it fetches a result page. A view of rows the warehouse keeps
    /// producing therefore never returns a first batch, and once a batch is
    /// returned no statement runs that releasing the stream could stop.
    fn long_read(&self) -> Option<Plan> {
        None
    }

    /// Unity Catalog's `information_schema` takes no locks that a reader
    /// could wait for, so nothing makes the connector's metadata reads wait.
    fn block_metadata(&self) -> Option<(TableReference, ())> {
        None
    }

    /// No query of the principal on the warehouse, started during the run
    /// and not the fixture's own, has yet to reach a final state, by the
    /// query history.
    ///
    /// The history lists a query only after a delay, so before answering
    /// that none runs the fixture waits until it lists a statement started
    /// after the connector's.
    fn source_is_idle(&self) -> bool {
        self.stop_case_step("the query history to show the source query ended");
        if !self.workspace.unfinished_queries().is_empty() {
            return false;
        }
        self.workspace.await_history();
        let idle = self.workspace.unfinished_queries().is_empty();
        if idle {
            self.stop_case_step("the session's next request");
        }
        idle
    }

    fn known_interruption_deviations(&self) -> Vec<(Interruption, &'static str)> {
        Vec::new()
    }

    fn break_connections(&self) {
        self.stop_case_step("the read after its connections broke");
        self.proxy.break_connections();
    }
}
