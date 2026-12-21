//! The Snowflake error table and the redaction of the ADBC driver's
//! diagnostics.
//!
//! The driver passes a Snowflake error's number as the ADBC vendor code and
//! its SQLSTATE beside it, with a message that gosnowflake words as
//! `[snowflake] 002003 (42S02): <text> (query ID: <id>)`. A failure that is
//! no Snowflake error, such as a broken connection, carries only its text.

use adbc_core::error::Status;
use connector_adbc::{AdbcDiagnostic, AdbcStatus};
use connector_sdk::{ErrorClass, ErrorHandler, ErrorKind};

/// The Snowflake connector's handling of the ADBC driver's errors.
pub struct SnowflakeErrorHandler;

/// The SQLSTATE gosnowflake gives every rejected login.
const LOGIN_REJECTED: &[u8; 5] = b"08004";

/// Error numbers the table classifies.
mod number {
    /// The object does not exist or is not authorized.
    pub(super) const OBJECT_NOT_FOUND: i32 = 2003;
    /// Insufficient privileges to operate on the object.
    pub(super) const INSUFFICIENT_PRIVILEGES: i32 = 3001;
    /// No active warehouse selected in the current session.
    pub(super) const NO_ACTIVE_WAREHOUSE: i32 = 606;
    /// At login: the role is not granted to the user.
    pub(super) const ROLE_NOT_AUTHORIZED: i32 = 390_189;
    /// At login: the session's warehouse, database, or schema does not
    /// exist or is not authorized.
    pub(super) const DEFAULT_OBJECT_NOT_AUTHORIZED: i32 = 390_201;
    /// gosnowflake: Snowflake answered a login with HTTP 502, 503, or 504.
    pub(super) const SERVICE_UNAVAILABLE: i32 = 260_007;
}

/// The vendor code the driver gives an error that is no Snowflake error:
/// ADBC's marker that the error carries driver-specific details.
const NO_SNOWFLAKE_NUMBER: i32 = i32::MIN;

/// How the driver words a timestamp outside the nanosecond range, 1677 to
/// 2262, which it reports instead of letting the value overflow.
const NANOSECOND_OVERFLOW: &str = "overflows when converted to nanoseconds";

/// How gosnowflake words a request it stopped retrying, which carries no
/// cause but an HTTP status when one arrived: `timeout after 10s and 8
/// attempts. HTTP Status: 503. Hanging?`.
const RETRIES_EXHAUSTED: &str = "timeout after ";

/// How Go's HTTP client words a request that failed before a response
/// arrived: the method and the quoted URL, then the cause.
const FAILED_REQUESTS: [&str; 4] = ["Post \"http", "Get \"http", "Put \"http", "Head \"http"];

impl ErrorHandler for SnowflakeErrorHandler {
    type Diagnostic = AdbcDiagnostic;

    /// The Snowflake error table, applied before the SQLSTATE classes.
    fn classify(diagnostic: &AdbcDiagnostic) -> Option<ErrorClass> {
        classify(
            diagnostic.status(),
            diagnostic.sqlstate_bytes(),
            diagnostic.vendor_code(),
            diagnostic.message(),
        )
    }

    /// Removes the query string of every quoted URL, since a failed result
    /// download names its presigned cloud storage URL, whose query string
    /// is a credential for the result; and removes a syntax error's text,
    /// which quotes the statement and so the filter's literals. The error
    /// number and the query ID stay.
    fn redact(diagnostic: AdbcDiagnostic) -> AdbcDiagnostic {
        let mut message = without_url_queries(diagnostic.message());
        if let Some(start) = message.find("syntax error") {
            let query_id = message
                .rfind(" (query ID: ")
                .filter(|&at| at > start)
                .map_or("", |at| &message[at..]);
            message = format!(
                "{}syntax error: the statement's text was removed{query_id}",
                &message[..start]
            );
        }
        if message == diagnostic.message() {
            return diagnostic;
        }
        AdbcDiagnostic::new(
            diagnostic.status(),
            message,
            *diagnostic.sqlstate_bytes(),
            diagnostic.vendor_code(),
            diagnostic.details().clone(),
        )
    }
}

/// `message` with the query string of every URL Go quotes, `"http...?..."`,
/// replaced by `?<removed>`.
fn without_url_queries(message: &str) -> String {
    let mut redacted = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(start) = rest.find("\"http") {
        let (before, url) = rest.split_at(start + 1);
        redacted.push_str(before);
        let end = url.find('"').unwrap_or(url.len());
        let (url, after) = url.split_at(end);
        match url.split_once('?') {
            Some((base, _)) => {
                redacted.push_str(base);
                redacted.push_str("?<removed>");
            }
            None => redacted.push_str(url),
        }
        rest = after;
    }
    redacted.push_str(rest);
    redacted
}

/// Classifies a Snowflake error by its number and SQLSTATE, and by their
/// text a timestamp the driver cannot read in nanoseconds, a private key it
/// cannot read, and a failed request; `None` leaves it to the SQLSTATE
/// classes and the ADBC status.
///
/// The driver reports a timestamp it cannot read with an ADBC status only
/// when it converts the value before `ExecuteQuery` returns: in a result
/// Snowflake sends as JSON rather than Arrow. An Arrow result's batches,
/// the first included, are converted while the result stream is read, so
/// the error arrives as text alone, which `connector-adbc` reports as
/// `data-source` without consulting this table
/// ([apache/arrow-adbc#4984](https://github.com/apache/arrow-adbc/issues/4984)).
///
/// A missing table, schema, or database is `not found`, not `does not
/// exist`, because Snowflake reports an object the role holds no privilege
/// on the same way. Every rejected login is `authentication`, whatever its
/// number, except for a role or a default object the login names.
pub(crate) fn classify(
    status: AdbcStatus,
    sqlstate: &[u8; 5],
    vendor_code: i32,
    message: &str,
) -> Option<ErrorClass> {
    if sqlstate == LOGIN_REJECTED {
        return Some(match vendor_code {
            number::ROLE_NOT_AUTHORIZED => permission_denied(),
            number::DEFAULT_OBJECT_NOT_AUTHORIZED => ErrorClass::new(
                ErrorKind::InvalidSettings,
                false,
                "the warehouse of the session does not exist or is not authorized",
            ),
            _ => ErrorClass::new(
                ErrorKind::Authentication,
                false,
                "Snowflake rejected the login",
            ),
        });
    }
    let by_number = match vendor_code {
        number::OBJECT_NOT_FOUND => Some(ErrorClass::new(
            ErrorKind::NotFound,
            false,
            "a registered table is not found; the role may not see it",
        )),
        number::INSUFFICIENT_PRIVILEGES => Some(permission_denied()),
        number::NO_ACTIVE_WAREHOUSE => Some(ErrorClass::new(
            ErrorKind::InvalidSettings,
            false,
            "the session has no warehouse; set the `warehouse` option or a default \
             warehouse for the user",
        )),
        number::SERVICE_UNAVAILABLE => Some(unavailable()),
        _ => None,
    };
    by_number
        .or_else(|| {
            let overflow = message.contains(NANOSECOND_OVERFLOW);
            (overflow && is_driver_error(sqlstate, vendor_code)).then(|| {
                ErrorClass::new(
                    ErrorKind::Data,
                    false,
                    "a timestamp of precision 7 to 9 is outside the years 1677 to 2262, \
                     which the driver reads in nanoseconds",
                )
            })
        })
        .or_else(|| unreadable_private_key(status, message))
        .or_else(|| failed_request(sqlstate, vendor_code, message))
}

/// The driver reads the private key when the Data Source opens and reports
/// a key it cannot read as invalid arguments, naming the key but not its
/// contents.
fn unreadable_private_key(status: AdbcStatus, message: &str) -> Option<ErrorClass> {
    let lower = message.to_ascii_lowercase();
    (status == AdbcStatus::Known(Status::InvalidArguments)
        && (lower.contains("private key") || lower.contains("pkcs8")))
    .then(|| {
        ErrorClass::new(
            ErrorKind::InvalidSettings,
            false,
            "the `private_key` option is not a PKCS#8 RSA private key the driver can read",
        )
    })
}

/// Classifies an HTTP request that failed, as Go's HTTP client and
/// gosnowflake's retries word it; such a failure is no Snowflake error and
/// has no number or SQLSTATE.
///
/// Retries that ended on HTTP 429 or 503 are `resource`; on another HTTP
/// status, `data-source`; without a response, and any request whose
/// connection failed, `connection`. All are retryable.
fn failed_request(sqlstate: &[u8; 5], vendor_code: i32, message: &str) -> Option<ErrorClass> {
    if !is_driver_error(sqlstate, vendor_code) {
        return None;
    }
    if message.contains(RETRIES_EXHAUSTED) && message.contains(" attempts") {
        let status = message
            .split("HTTP Status: ")
            .nth(1)
            .and_then(|rest| rest.get(..3));
        return Some(match status {
            Some("429" | "503") => unavailable(),
            Some(_) => ErrorClass::new(
                ErrorKind::DataSource,
                true,
                "Snowflake failed a request after the driver's retries",
            ),
            None => connection_failed(),
        });
    }
    FAILED_REQUESTS
        .iter()
        .any(|request| message.contains(request))
        .then(connection_failed)
}

/// Whether an error is the driver's or gosnowflake's own rather than
/// Snowflake's: it has no Snowflake error number and no SQLSTATE.
fn is_driver_error(sqlstate: &[u8; 5], vendor_code: i32) -> bool {
    matches!(vendor_code, 0 | NO_SNOWFLAKE_NUMBER) && matches!(sqlstate, [0, 0, 0, 0, 0] | b"00000")
}

fn connection_failed() -> ErrorClass {
    ErrorClass::new(
        ErrorKind::Connection,
        true,
        "the connection to Snowflake failed",
    )
}

fn unavailable() -> ErrorClass {
    ErrorClass::new(
        ErrorKind::Resource,
        true,
        "Snowflake is busy or temporarily unavailable",
    )
}

fn permission_denied() -> ErrorClass {
    ErrorClass::new(
        ErrorKind::PermissionDenied,
        false,
        "the role lacks a privilege the request needs",
    )
}

#[cfg(test)]
mod tests {
    use connector_adbc::AdbcDetails;
    use connector_sdk::Connector;

    use super::*;
    use crate::SnowflakeConnector;

    const NO_SQLSTATE: &[u8; 5] = b"\0\0\0\0\0";

    fn diagnostic(status: Status, sqlstate: &[u8; 5], code: i32, message: &str) -> AdbcDiagnostic {
        AdbcDiagnostic::new(
            AdbcStatus::Known(status),
            message,
            *sqlstate,
            code,
            AdbcDetails::Missing,
        )
    }

    fn kind(status: Status, sqlstate: &[u8; 5], code: i32, message: &str) -> (ErrorKind, bool) {
        let error = SnowflakeConnector::classify(diagnostic(status, sqlstate, code, message));
        (error.kind(), error.retryable())
    }

    /// A Snowflake error as the driver words it.
    fn snowflake(code: i32, sqlstate: &str, text: &str) -> String {
        format!("[snowflake] {code:06} ({sqlstate}): {text} (query ID: 01b2-0000-abcd)")
    }

    #[test]
    fn rejected_logins_are_authentication_except_for_the_role_and_warehouse() {
        for (code, text, expected) in [
            (
                390_100,
                "Incorrect username or password was specified.",
                (ErrorKind::Authentication, false),
            ),
            (
                390_144,
                "JWT token is invalid.",
                (ErrorKind::Authentication, false),
            ),
            (
                390_303,
                "Programmatic access token is invalid.",
                (ErrorKind::Authentication, false),
            ),
            (
                260_008,
                "failed to connect to db. verify account name is correct. HTTP: 403",
                (ErrorKind::Authentication, false),
            ),
            (
                390_189,
                "Role 'ADMIN' specified in the connect string is not granted to this user.",
                (ErrorKind::PermissionDenied, false),
            ),
            (
                390_201,
                "The requested warehouse does not exist or not authorized.",
                (ErrorKind::InvalidSettings, false),
            ),
        ] {
            let message = format!("[snowflake] {code:06} (08004): {text}");
            assert_eq!(
                kind(Status::Unauthorized, LOGIN_REJECTED, code, &message),
                expected,
                "{message}"
            );
        }
    }

    #[test]
    fn statement_errors_are_classified_by_their_number() {
        for (status, code, sqlstate, text, expected) in [
            (
                Status::NotFound,
                2003,
                "42S02",
                "SQL compilation error:\nObject 'SALES.PUBLIC.T' does not exist or not \
                 authorized.",
                (ErrorKind::NotFound, false),
            ),
            (
                Status::NotFound,
                2003,
                "02000",
                "SQL compilation error:\nSchema 'SALES.GONE' does not exist or not authorized.",
                (ErrorKind::NotFound, false),
            ),
            (
                Status::Internal,
                3001,
                "42501",
                "SQL access control error:\nInsufficient privileges to operate on table 'T'",
                (ErrorKind::PermissionDenied, false),
            ),
            (
                Status::Internal,
                606,
                "57P03",
                "No active warehouse selected in the current session.  Select an active \
                 warehouse with the 'use warehouse' command.",
                (ErrorKind::InvalidSettings, false),
            ),
            (
                Status::IO,
                260_007,
                "08001",
                "failed to connect to db. service unavailable. HTTP: 503",
                (ErrorKind::Resource, true),
            ),
        ] {
            let sqlstate: [u8; 5] = sqlstate.as_bytes().try_into().unwrap();
            let message = snowflake(code, std::str::from_utf8(&sqlstate).unwrap(), text);
            assert_eq!(
                kind(status, &sqlstate, code, &message),
                expected,
                "{message}"
            );
        }
    }

    #[test]
    fn other_errors_fall_back_to_sqlstate_classes_and_adbc_status() {
        assert_eq!(
            kind(
                Status::Internal,
                b"42000",
                904,
                &snowflake(
                    904,
                    "42000",
                    "SQL compilation error: invalid identifier 'X'"
                )
            ),
            (ErrorKind::Internal, false)
        );
        assert_eq!(
            kind(
                Status::Internal,
                b"22018",
                100_038,
                &snowflake(100_038, "22018", "Numeric value 'abc' is not recognized")
            ),
            (ErrorKind::DataSource, false)
        );
        assert_eq!(
            kind(Status::IO, NO_SQLSTATE, 0, "context deadline exceeded"),
            (ErrorKind::Connection, true)
        );
        assert_eq!(
            kind(Status::Internal, NO_SQLSTATE, 0, "context canceled"),
            (ErrorKind::Internal, false)
        );
    }

    #[test]
    fn failed_requests_are_classified_by_their_outcome() {
        for (message, expected) in [
            (
                "Post \"https://myorg-myaccount.snowflakecomputing.com:443/queries/v1/\
                 query-request?requestId=1\": read tcp 10.0.0.1:5000->10.0.0.2:443: read: \
                 connection reset by peer",
                (ErrorKind::Connection, true),
            ),
            (
                "Get \"https://sfc-ds2.s3.amazonaws.com/results/chunk_0?X-Amz=1\": \
                 proxyconnect tcp: dial tcp 127.0.0.1:9: connect: connection refused",
                (ErrorKind::Connection, true),
            ),
            (
                "timeout after 10s and 8 attempts. Hanging?",
                (ErrorKind::Connection, true),
            ),
            (
                "timeout after 0s and 8 attempts. HTTP Status: 503. Hanging?",
                (ErrorKind::Resource, true),
            ),
            (
                "timeout after 0s and 8 attempts. HTTP Status: 429. Hanging?",
                (ErrorKind::Resource, true),
            ),
            (
                "timeout after 0s and 8 attempts. HTTP Status: 500. Hanging?",
                (ErrorKind::DataSource, true),
            ),
        ] {
            assert_eq!(
                kind(Status::Internal, NO_SQLSTATE, 0, message),
                expected,
                "{message}"
            );
        }
        // The driver marks such errors with ADBC's private vendor code.
        assert_eq!(
            kind(
                Status::Internal,
                NO_SQLSTATE,
                NO_SNOWFLAKE_NUMBER,
                "Post \"https://myorg-myaccount.snowflakecomputing.com:443/queries/v1/\
                 query-request\": unexpected EOF"
            ),
            (ErrorKind::Connection, true)
        );
        // The same words in a Snowflake error decide nothing.
        assert_eq!(
            kind(
                Status::Internal,
                b"42000",
                904,
                &snowflake(904, "42000", "invalid identifier 'Post \"http'")
            ),
            (ErrorKind::Internal, false)
        );
    }

    #[test]
    fn a_timestamp_outside_the_nanosecond_range_is_a_data_error() {
        let message = "timestamp 0001-01-01 00:00:00 +0000 UTC overflows when converted to \
                       nanoseconds";
        assert_eq!(
            kind(Status::Internal, NO_SQLSTATE, NO_SNOWFLAKE_NUMBER, message),
            (ErrorKind::Data, false)
        );
        // The same words in a Snowflake error decide nothing.
        assert_eq!(
            kind(
                Status::Internal,
                b"22018",
                100_038,
                &snowflake(
                    100_038,
                    "22018",
                    "Numeric value 'overflows when converted to \
                                               nanoseconds' is not recognized"
                )
            ),
            (ErrorKind::DataSource, false)
        );
    }

    #[test]
    fn an_unreadable_private_key_is_invalid_settings() {
        for message in [
            "Failed to parse PEM block containing the private key",
            "[Snowflake] failed parsing PKCS8 private key: asn1: structure error",
            "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password is not configured",
        ] {
            assert_eq!(
                kind(Status::InvalidArguments, NO_SQLSTATE, 0, message),
                (ErrorKind::InvalidSettings, false),
                "{message}"
            );
        }
        assert_eq!(
            kind(Status::Internal, NO_SQLSTATE, 0, "private key"),
            (ErrorKind::Internal, false)
        );
    }

    #[test]
    fn a_syntax_error_loses_the_statement_text_and_keeps_its_query_id() {
        let message = snowflake(
            1003,
            "42000",
            "SQL compilation error:\nsyntax error line 1 at position 40 unexpected 'secret'.",
        );
        let error = SnowflakeConnector::classify(diagnostic(
            Status::InvalidArguments,
            b"42000",
            1003,
            &message,
        ));
        let redacted = error.data_source_message().unwrap();
        assert!(!redacted.contains("secret"), "{redacted}");
        assert_eq!(
            redacted,
            "[snowflake] 001003 (42000): SQL compilation error:\nsyntax error: the statement's \
             text was removed (query ID: 01b2-0000-abcd)"
        );
        assert_eq!(error.kind(), ErrorKind::Internal);
        assert_eq!(error.data_source_code(), Some("42000"));
    }

    #[test]
    fn presigned_urls_lose_their_query_strings() {
        let message = "Get \"https://sfc-ds2.s3.amazonaws.com/results/chunk_0?\
                       X-Amz-Credential=AKIA%2Fsecret&X-Amz-Signature=deadbeef\": read tcp \
                       10.0.0.1:5000->10.0.0.2:443: read: connection reset by peer";
        let error = SnowflakeConnector::classify(diagnostic(
            Status::Internal,
            NO_SQLSTATE,
            NO_SNOWFLAKE_NUMBER,
            message,
        ));
        assert_eq!(error.kind(), ErrorKind::Connection);
        assert_eq!(
            error.data_source_message(),
            Some(
                "Get \"https://sfc-ds2.s3.amazonaws.com/results/chunk_0?<removed>\": read tcp \
                 10.0.0.1:5000->10.0.0.2:443: read: connection reset by peer"
            )
        );
        assert_eq!(
            without_url_queries("a \"http://h/p\" b \"https://h/q?x=1\" \"http://h?y"),
            "a \"http://h/p\" b \"https://h/q?<removed>\" \"http://h?<removed>"
        );
    }

    #[test]
    fn other_messages_are_kept() {
        let text = snowflake(
            2003,
            "42S02",
            "SQL compilation error:\nObject 'SALES.PUBLIC.T' does not exist or not authorized.",
        );
        let error =
            SnowflakeConnector::classify(diagnostic(Status::NotFound, b"42S02", 2003, &text));
        assert_eq!(error.data_source_message(), Some(text.as_str()));
    }
}
