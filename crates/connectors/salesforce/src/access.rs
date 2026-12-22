//! Reaching Salesforce: the runtime the client runs on and the client of each
//! opened Data Source. Reads run on the runtime through
//! [`ExecutionOutput::blocking`](connector_sdk::ExecutionOutput::blocking).

use std::time::Duration;

use connector_salesforce_client::{Client, Error};
use connector_sdk::{
    Access, Component, ConnectionOptions, Connector, ConnectorError, DataSourceAccess, ErrorClass,
    ErrorKind, LibrarySettings,
};
use tokio::runtime::{Builder, Handle, Runtime};

use crate::{SalesforceConnector, error_handler, options};

/// How many worker threads drive the client's I/O and timers. Every pull
/// runs its future on the pulling thread, so the workers only serve the
/// drivers and the HTTP connections' background tasks.
const WORKER_THREADS: usize = 1;

/// Direct access through the Salesforce REST API client.
pub struct SalesforceAccess;

/// One opened Data Source, and each of its sessions: a client for the org and
/// the runtime its requests run on.
///
/// Clones share one HTTP client and one access token. A session holds no
/// connection of its own; the HTTP client opens connections as requests need
/// them.
#[derive(Clone)]
pub struct SalesforceSession {
    pub(crate) client: Client,
    pub(crate) runtime: Handle,
}

impl Access<SalesforceConnector> for SalesforceAccess {
    type Library = Runtime;
    type DataSource = SalesforceSession;
    type Session = SalesforceSession;
    type Diagnostic = Error;

    fn description() -> DataSourceAccess {
        DataSourceAccess::Direct
    }

    fn open_library(_settings: &LibrarySettings) -> Result<Runtime, ConnectorError> {
        Builder::new_multi_thread()
            .worker_threads(WORKER_THREADS)
            .thread_name("salesforce-connector")
            .enable_all()
            .build()
            .map_err(|_| {
                ConnectorError::new(
                    ErrorKind::Resource,
                    true,
                    "the Salesforce connector cannot start its runtime",
                )
            })
    }

    /// Creates the client and obtains an access token, so that invalid
    /// credentials are reported here rather than by the first request.
    fn open_data_source(
        runtime: &Runtime,
        _connector: &str,
        options: ConnectionOptions,
        connection_timeout: Option<Duration>,
    ) -> Result<SalesforceSession, ConnectorError> {
        let config = options::client_config(&options, connection_timeout)?;
        drop(options);
        let client = Client::new(config).map_err(SalesforceConnector::classify)?;
        let authenticate = client.authenticate();
        let authenticated = match connection_timeout {
            Some(limit) => runtime
                .block_on(async { tokio::time::timeout(limit, authenticate).await })
                .map_err(|_| {
                    ConnectorError::new(
                        ErrorKind::Timeout,
                        true,
                        "authenticating to Salesforce exceeded the connection timeout",
                    )
                })?,
            None => runtime.block_on(authenticate),
        };
        authenticated.map_err(SalesforceConnector::classify)?;
        Ok(SalesforceSession {
            client,
            runtime: runtime.handle().clone(),
        })
    }

    fn open_session(data_source: &SalesforceSession) -> Result<SalesforceSession, ConnectorError> {
        Ok(data_source.clone())
    }

    fn component(_session: &SalesforceSession) -> Option<Component> {
        None
    }

    fn error(diagnostic: Error, class: Option<ErrorClass>) -> ConnectorError {
        error_handler::error(diagnostic, class)
    }
}
