//! Reaching DynamoDB: the runtime the AWS SDK runs on and the client of each
//! opened Data Source. Reads run on the runtime through
//! [`ExecutionOutput::blocking`](connector_sdk::ExecutionOutput::blocking).

use std::time::Duration;

use aws_sdk_dynamodb::Client;
use connector_sdk::{
    Access, Component, ConnectionOptions, Connector, ConnectorError, DataSourceAccess, ErrorClass,
    ErrorKind, LibrarySettings,
};
use tokio::runtime::{Builder, Handle, Runtime};

use crate::{
    DynamoDbConnector, Error,
    error_handler::{self, ACCESS_DENIED},
    options,
};

/// How many worker threads drive the SDK's I/O and timers. Every pull runs
/// its future on the pulling thread, so the workers only serve the drivers
/// and the HTTP connections' background tasks.
const WORKER_THREADS: usize = 1;

/// Direct access through the AWS SDK for Rust.
pub struct DynamoDbAccess;

/// One opened Data Source, and each of its sessions: a DynamoDB client for
/// the account and Region, and the runtime its requests run on.
///
/// Clones share one HTTP client and one credentials cache. A session holds no
/// connection of its own; the HTTP client opens connections as requests need
/// them.
#[derive(Clone)]
pub struct DynamoDbSession {
    pub(crate) client: Client,
    pub(crate) runtime: Handle,
}

impl Access<DynamoDbConnector> for DynamoDbAccess {
    type Library = Runtime;
    type DataSource = DynamoDbSession;
    type Session = DynamoDbSession;
    type Diagnostic = Error;

    fn description() -> DataSourceAccess {
        DataSourceAccess::Direct
    }

    fn open_library(_settings: &LibrarySettings) -> Result<Runtime, ConnectorError> {
        Builder::new_multi_thread()
            .worker_threads(WORKER_THREADS)
            .thread_name("dynamodb-connector")
            .enable_all()
            .build()
            .map_err(|_| {
                ConnectorError::new(
                    ErrorKind::Resource,
                    true,
                    "the DynamoDB connector cannot start its runtime",
                )
            })
    }

    /// Creates the client and lists at most one table, so that missing or
    /// invalid credentials and an unreachable endpoint are reported here
    /// rather than by the first request.
    ///
    /// Credentials that may not list tables still open: they may read the
    /// tables they are granted.
    fn open_data_source(
        runtime: &Runtime,
        _connector: &str,
        options: ConnectionOptions,
        connection_timeout: Option<Duration>,
    ) -> Result<DynamoDbSession, ConnectorError> {
        let config = options::ClientConfig::new(&options, connection_timeout)?;
        drop(options);
        let check = async {
            let client = config.client().await;
            match client.list_tables().limit(1).send().await {
                Ok(_) => Ok(client),
                Err(error) => match Error::from(error) {
                    error if error.code() == Some(ACCESS_DENIED) => Ok(client),
                    error => Err(DynamoDbConnector::classify(error)),
                },
            }
        };
        let client = match connection_timeout {
            Some(limit) => runtime
                .block_on(async { tokio::time::timeout(limit, check).await })
                .map_err(|_| {
                    ConnectorError::new(
                        ErrorKind::Timeout,
                        true,
                        "reaching DynamoDB exceeded the connection timeout",
                    )
                })?,
            None => runtime.block_on(check),
        }?;
        Ok(DynamoDbSession {
            client,
            runtime: runtime.handle().clone(),
        })
    }

    fn open_session(data_source: &DynamoDbSession) -> Result<DynamoDbSession, ConnectorError> {
        Ok(data_source.clone())
    }

    fn component(_session: &DynamoDbSession) -> Option<Component> {
        None
    }

    fn error(diagnostic: Error, class: Option<ErrorClass>) -> ConnectorError {
        error_handler::error(diagnostic, class)
    }
}
