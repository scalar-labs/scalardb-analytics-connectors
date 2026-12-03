//! The ADBC Driver Foundry Snowflake driver loaded from the ADBC driver
//! directory, against local endpoints that are no Snowflake account.
//!
//! No account is needed, and nothing is sent beyond `127.0.0.1`. The driver
//! reaches Snowflake at `<account>.snowflakecomputing.com` and has no option
//! for another host, so each case that opens a session runs in a child
//! process whose `HTTPS_PROXY` names a local port: gosnowflake sends every
//! request through the proxy the environment names, and there nothing
//! answers or the connection closes at once. The child also sets
//! `SNOWFLAKE_DISABLE_PLATFORM_DETECTION`, without which gosnowflake probes
//! the cloud providers' metadata endpoints on its first login. The Go
//! runtime reads the environment once, when the driver loads, which is why a
//! child process is needed.
//!
//! The tests check that the failures are classified and reveal no
//! credential. They are skipped when `ADBC_DRIVER_DIRECTORY` is not set, as
//! outside `nix develop`.

use std::{
    net::{Ipv4Addr, TcpListener},
    path::PathBuf,
    process::Command,
    sync::Arc,
    thread,
    time::Duration,
};

use connector_sdk::{
    ConnectorError, ErrorKind, LibrarySettings, SecretString,
    runtime::{BuiltInConnector, Library},
};
use connector_snowflake::{CONNECTOR, SnowflakeConnector};

const PASSWORD: &str = "snowflake-driver-test-password";
const TOKEN: &str = "snowflake-driver-test-token";
/// A PKCS#8 block of the RSA algorithm, which the connector accepts, whose
/// three key bytes the driver cannot read as an RSA key.
const UNREADABLE_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMBcCAQAwDQYJKoZIhvcNAQEBBQAEA6q7zA==\n-----END PRIVATE KEY-----\n";
const KEY_BODY: &str = "MBcCAQAwDQYJKoZIhvcNAQEBBQAEA6q7zA==";

/// Set in a child process, which then runs its case.
const CHILD: &str = "SNOWFLAKE_DRIVER_TEST_CHILD";

/// The ADBC driver directory, or `None`, after saying why, when it is not
/// set.
fn driver_directory() -> Option<PathBuf> {
    let directory = std::env::var_os("ADBC_DRIVER_DIRECTORY");
    if directory.is_none() {
        eprintln!(
            "skipped: ADBC_DRIVER_DIRECTORY is not set; run inside `nix develop`, which \
             provides the Snowflake driver"
        );
    }
    directory.map(PathBuf::from)
}

/// The library with the Snowflake Connector and the ADBC driver directory.
fn library(directory: PathBuf) -> Arc<Library> {
    let settings = LibrarySettings {
        adbc_driver_directory: Some(directory),
        odbc_driver_directory: None,
    };
    Library::initialize(
        &[BuiltInConnector::of::<SnowflakeConnector>()],
        &settings,
        "driver-test",
    )
    .expect("the library initializes")
}

/// Options for an account that does not exist, with `credential` as the
/// one authentication.
fn options(credential: (&str, &str)) -> Vec<(String, SecretString)> {
    [
        ("account", "driver-test-account"),
        ("user", "DRIVER_TEST"),
        ("warehouse", "DRIVER_TEST_WH"),
        credential,
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), SecretString::new(value.to_owned())))
    .collect()
}

/// Fails when any text of `error` holds a credential.
fn assert_reveals_no_secret(error: &ConnectorError) {
    let texts = [
        error.safe_message().to_owned(),
        error.data_source_message().unwrap_or_default().to_owned(),
        format!("{:?}", error.diagnostics()),
    ];
    for text in texts {
        for secret in [PASSWORD, TOKEN, KEY_BODY] {
            assert!(!text.contains(secret), "an error reveals a secret: {text}");
        }
    }
}

/// A port on `127.0.0.1` that nothing listens on.
fn closed_port() -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.local_addr().unwrap().port()
}

/// A port on `127.0.0.1` whose listener closes every connection at once.
fn closing_port() -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for connection in listener.incoming() {
            drop(connection);
        }
    });
    port
}

/// Runs the test `name` again in a child process whose driver reaches
/// Snowflake through a proxy at `127.0.0.1:port`, and fails when it fails.
fn run_in_child(name: &str, port: u16) {
    let proxy = format!("http://127.0.0.1:{port}");
    let status = Command::new(std::env::current_exe().expect("the test binary is known"))
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, "1")
        .env("HTTPS_PROXY", &proxy)
        .env("https_proxy", &proxy)
        .env("HTTP_PROXY", &proxy)
        .env("http_proxy", &proxy)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", "true")
        .status()
        .expect("the test binary runs");
    assert!(status.success(), "the case failed in its child process");
}

/// Opens a Data Source and a session with each authentication, which must
/// fail as a retryable connection error; the Data Source opens, since the
/// driver logs in only when a session opens.
fn assert_sessions_fail_to_connect(directory: PathBuf) {
    let library = library(directory);
    for credential in [("password", PASSWORD), ("token", TOKEN)] {
        let data_source = library
            .open_data_source(CONNECTOR, options(credential), Some(Duration::from_secs(5)))
            .expect("the Data Source opens without connecting");
        let error = data_source
            .open_session()
            .err()
            .expect("no Snowflake answers");
        assert_eq!(error.kind(), ErrorKind::Connection, "{error:?}");
        assert!(error.retryable(), "{error:?}");
        assert_reveals_no_secret(&error);
    }
}

#[test]
fn a_closed_port_is_a_connection_error() {
    let Some(directory) = driver_directory() else {
        return;
    };
    if std::env::var_os(CHILD).is_none() {
        run_in_child("a_closed_port_is_a_connection_error", closed_port());
        return;
    }
    assert_sessions_fail_to_connect(directory);
}

#[test]
fn a_connection_closed_at_once_is_a_connection_error() {
    let Some(directory) = driver_directory() else {
        return;
    };
    if std::env::var_os(CHILD).is_none() {
        run_in_child(
            "a_connection_closed_at_once_is_a_connection_error",
            closing_port(),
        );
        return;
    }
    assert_sessions_fail_to_connect(directory);
}

/// The driver reads the private key when the Data Source opens, before any
/// connection, so this case needs no proxy.
#[test]
fn a_private_key_the_driver_cannot_read_is_invalid_settings() {
    let Some(directory) = driver_directory() else {
        return;
    };
    let error = library(directory)
        .open_data_source(
            CONNECTOR,
            options(("private_key", UNREADABLE_KEY)),
            Some(Duration::from_secs(5)),
        )
        .err()
        .expect("the driver refuses the key");
    assert_eq!(error.kind(), ErrorKind::InvalidSettings, "{error:?}");
    assert!(!error.retryable());
    assert_reveals_no_secret(&error);
}
