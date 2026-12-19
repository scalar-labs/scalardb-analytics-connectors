//! The connection options, their validation, and the ADBC driver options
//! built from them.
//!
//! [`SnowflakeOptions::driver_options`] is the one place that knows the
//! driver's option names; another ADBC driver changes only that function.

use std::time::Duration;

use adbc_core::options::{OptionDatabase, OptionValue as AdbcOptionValue};
use base64::{Engine, engine::general_purpose::STANDARD};
use connector_sdk::{
    ConnectionOptions, ConnectorError, ErrorKind, OptionDescriptor, OptionValue, OptionValueType,
    SecretString,
};

const ACCOUNT: &str = "account";
const USER: &str = "user";
const PASSWORD: &str = "password";
const TOKEN: &str = "token";
const PRIVATE_KEY: &str = "private_key";
const WAREHOUSE: &str = "warehouse";
const ROLE: &str = "role";
const DATABASE: &str = "database";

/// The domain of Snowflake's host names, which an account identifier does
/// not include.
const HOST_DOMAIN: &str = ".snowflakecomputing.com";

/// The PEM boundaries of an unencrypted PKCS#8 private key.
const PKCS8_BEGIN: &str = "-----BEGIN PRIVATE KEY-----";
const PKCS8_END: &str = "-----END PRIVATE KEY-----";

/// The DER encoding of the object identifier of the `rsaEncryption`
/// algorithm, 1.2.840.113549.1.1.1.
const RSA_ENCRYPTION_OID: [u8; 11] = [
    0x06, 0x09, 0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x01,
];

/// Driver options fixed for every Data Source:
///
/// - `NUMBER` values arrive as `Decimal128` of their declared precision and
///   scale, never as integers or floating-point numbers;
/// - timestamps of precision 7 to 9 arrive in nanoseconds, and a value
///   outside the nanosecond range fails the read rather than overflowing;
/// - the driver sends no usage telemetry;
/// - a failed result download fails the read rather than being retried
///   from the start, which could deliver rows twice.
const FIXED_DRIVER_OPTIONS: [(&str, &str); 4] = [
    (
        "adbc.snowflake.sql.client_option.use_high_precision",
        "true",
    ),
    (
        "adbc.snowflake.sql.client_option.max_timestamp_precision",
        "nanoseconds_error_on_overflow",
    ),
    ("adbc.snowflake.sql.client_option.disable_telemetry", "true"),
    (
        "adbc.snowflake.sql.client_option.stream_retry_enabled",
        "false",
    ),
];

/// Every option the connector accepts.
pub(crate) fn descriptors() -> Vec<OptionDescriptor> {
    let option = |key: &str, secret, required, description: &str| OptionDescriptor {
        key: key.to_owned(),
        secret,
        required,
        value_type: OptionValueType::String,
        default: None,
        description: description.to_owned(),
    };
    vec![
        option(
            ACCOUNT,
            false,
            true,
            "Account identifier, such as myorg-myaccount, without .snowflakecomputing.com.",
        ),
        option(USER, false, true, "Login name of the Snowflake user."),
        option(
            PASSWORD,
            true,
            false,
            "Password of the user. Give exactly one of password, token, or private_key.",
        ),
        option(
            TOKEN,
            true,
            false,
            "Programmatic access token of the user. Give exactly one of password, token, \
             or private_key.",
        ),
        option(
            PRIVATE_KEY,
            true,
            false,
            "Unencrypted PKCS#8 RSA private key in PEM, for key-pair authentication. \
             Give exactly one of password, token, or private_key.",
        ),
        option(
            WAREHOUSE,
            false,
            false,
            "Virtual warehouse that runs the connector's queries; without it, the user's \
             default warehouse is used, and queries fail when the user has none.",
        ),
        option(
            ROLE,
            false,
            false,
            "Role of the session; without it, the user's default role is used.",
        ),
        option(
            DATABASE,
            false,
            false,
            "Database that the namespace and table lists are limited to, as Snowflake \
             stores its name; without it, every database the role can see is listed.",
        ),
    ]
}

/// Validated connection options of one Data Source.
///
/// `Debug` prints no credential.
#[derive(Debug)]
pub(crate) struct SnowflakeOptions {
    account: String,
    user: String,
    authentication: Authentication,
    warehouse: Option<String>,
    role: Option<String>,
    /// The `database` option: the one database listed, when given.
    pub(crate) database: Option<String>,
}

/// How the connector authenticates the user.
#[derive(Debug)]
enum Authentication {
    Password(SecretString),
    /// A programmatic access token.
    Token(SecretString),
    /// Key-pair authentication: an unencrypted PKCS#8 RSA private key in
    /// PEM.
    KeyPair(SecretString),
}

impl SnowflakeOptions {
    /// Validates the options beyond the descriptor's checks: the forms of the
    /// account identifier, the private key, and the optional names, and
    /// exactly one authentication.
    ///
    /// Errors are `invalid settings` naming the option, never its value.
    pub(crate) fn parse(options: &ConnectionOptions) -> Result<Self, ConnectorError> {
        let account = required_plain(options, ACCOUNT)?;
        if account.to_ascii_lowercase().ends_with(HOST_DOMAIN) {
            return Err(invalid(format!(
                "option `{ACCOUNT}` must be the account identifier, without `{HOST_DOMAIN}`"
            )));
        }
        if account.is_empty()
            || !account
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || "-_.".contains(character))
        {
            return Err(invalid(format!(
                "option `{ACCOUNT}` must be an account identifier of letters, digits, `-`, \
                 `_`, and `.`"
            )));
        }
        let user = required_plain(options, USER)?;
        if user.is_empty() {
            return Err(invalid(format!("option `{USER}` must not be empty")));
        }
        Ok(Self {
            account: account.to_owned(),
            user: user.to_owned(),
            authentication: authentication(options)?,
            warehouse: optional_name(options, WAREHOUSE)?,
            role: optional_name(options, ROLE)?,
            database: optional_name(options, DATABASE)?,
        })
    }

    /// The ADBC Driver Foundry Snowflake driver's database options.
    ///
    /// `connection_timeout` limits logging in, retries included, as the
    /// driver's login timeout. It does not become the driver's client
    /// timeout, which limits every HTTP request of the session, including
    /// the query requests Snowflake holds while a query runs and the result
    /// downloads. The `database` option is not passed: it narrows listing
    /// only, and generated SQL qualifies every table.
    pub(crate) fn driver_options(
        &self,
        connection_timeout: Option<Duration>,
    ) -> Vec<(OptionDatabase, AdbcOptionValue)> {
        let text = |value: &str| AdbcOptionValue::String(value.to_owned());
        let option = |key: &str, value: &str| (OptionDatabase::Other(key.to_owned()), text(value));
        let mut options = vec![
            option("adbc.snowflake.sql.account", &self.account),
            (OptionDatabase::Username, text(&self.user)),
        ];
        match &self.authentication {
            Authentication::Password(password) => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_snowflake"));
                options.push((OptionDatabase::Password, text(password.expose())));
            }
            Authentication::Token(token) => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_pat"));
                options.push(option(
                    "adbc.snowflake.sql.client_option.auth_token",
                    token.expose(),
                ));
            }
            Authentication::KeyPair(private_key) => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_jwt"));
                options.push(option(
                    "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value",
                    private_key.expose(),
                ));
            }
        }
        if let Some(warehouse) = &self.warehouse {
            options.push(option("adbc.snowflake.sql.warehouse", warehouse));
        }
        if let Some(role) = &self.role {
            options.push(option("adbc.snowflake.sql.role", role));
        }
        if let Some(timeout) = connection_timeout {
            options.push(option(
                "adbc.snowflake.sql.client_option.login_timeout",
                &format!("{}ms", timeout.as_millis().max(1)),
            ));
        }
        options.extend(
            FIXED_DRIVER_OPTIONS
                .iter()
                .map(|(key, value)| option(key, value)),
        );
        options
    }
}

/// Reads the one authentication the options give: a password, a token, or
/// a private key.
///
/// The private key must be an unencrypted PKCS#8 RSA key. The driver
/// assumes an RSA key without checking, and another key type panics inside
/// it, which disables the driver for the rest of the process; and it would
/// send an encrypted key's passphrase to Snowflake as a session parameter.
fn authentication(options: &ConnectionOptions) -> Result<Authentication, ConnectorError> {
    let password = secret(options, PASSWORD);
    let token = secret(options, TOKEN);
    let private_key = secret(options, PRIVATE_KEY);
    Ok(match (password, token, private_key) {
        (Some(password), None, None) => Authentication::Password(password),
        (None, Some(token), None) => Authentication::Token(token),
        (None, None, Some(private_key)) if is_rsa_pkcs8(private_key.expose()) => {
            Authentication::KeyPair(private_key)
        }
        (None, None, Some(_)) => {
            return Err(invalid(format!(
                "option `{PRIVATE_KEY}` must be an unencrypted PKCS#8 RSA private key in PEM, \
                 beginning with `{PKCS8_BEGIN}`"
            )));
        }
        _ => {
            return Err(invalid(format!(
                "exactly one of the options `{PASSWORD}`, `{TOKEN}`, and `{PRIVATE_KEY}` is \
                 required"
            )));
        }
    })
}

/// Whether `pem` is one unencrypted PKCS#8 PEM block whose key algorithm is
/// `rsaEncryption`: a `PrivateKeyInfo` sequence of a version integer and an
/// algorithm identifier sequence that starts with the algorithm's OID.
fn is_rsa_pkcs8(pem: &str) -> bool {
    let Some(body) = pem
        .trim()
        .strip_prefix(PKCS8_BEGIN)
        .and_then(|rest| rest.strip_suffix(PKCS8_END))
    else {
        return false;
    };
    let text: String = body.split_ascii_whitespace().collect();
    let Ok(der) = STANDARD.decode(text) else {
        return false;
    };
    let algorithm = der_element(&der, 0x30)
        .and_then(|(info, _)| der_element(info, 0x02))
        .and_then(|(_, rest)| der_element(rest, 0x30));
    algorithm.is_some_and(|(algorithm, _)| algorithm.starts_with(&RSA_ENCRYPTION_OID))
}

/// Splits one DER element of tag `tag` off the start of `input`: its
/// contents and what follows it.
fn der_element(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    let (&found, rest) = input.split_first()?;
    if found != tag {
        return None;
    }
    let (&first, rest) = rest.split_first()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let count = usize::from(first & 0x7F);
        if count == 0 || count > std::mem::size_of::<usize>() || rest.len() < count {
            return None;
        }
        let (bytes, rest) = rest.split_at(count);
        let length = bytes
            .iter()
            .fold(0_usize, |length, byte| (length << 8) | usize::from(*byte));
        (length, rest)
    };
    (rest.len() >= length).then(|| rest.split_at(length))
}

/// An optional name, which must not be empty when given.
fn optional_name(options: &ConnectionOptions, key: &str) -> Result<Option<String>, ConnectorError> {
    match plain(options, key) {
        Some("") => Err(invalid(format!("option `{key}` must not be empty"))),
        value => Ok(value.map(str::to_owned)),
    }
}

fn plain<'a>(options: &'a ConnectionOptions, key: &str) -> Option<&'a str> {
    match options.get(key) {
        Some(OptionValue::Plain(value)) => Some(value),
        Some(OptionValue::Secret(_)) | None => None,
    }
}

fn required_plain<'a>(
    options: &'a ConnectionOptions,
    key: &str,
) -> Result<&'a str, ConnectorError> {
    plain(options, key).ok_or_else(|| invalid(format!("option `{key}` is required")))
}

/// Copies a secret option into a value that is erased when dropped.
fn secret(options: &ConnectionOptions, key: &str) -> Option<SecretString> {
    match options.get(key) {
        Some(OptionValue::Secret(value)) => Some(SecretString::new(value.expose().to_owned())),
        Some(OptionValue::Plain(_)) | None => None,
    }
}

fn invalid(message: String) -> ConnectorError {
    ConnectorError::new(ErrorKind::InvalidSettings, false, message)
}

#[cfg(test)]
mod tests {
    use connector_sdk::{Connector, ConnectorDescriptor};

    use super::*;
    use crate::SnowflakeConnector;

    const PASSWORD_VALUE: &str = "snowflake-password-secret";
    const TOKEN_VALUE: &str = "snowflake-token-secret";
    /// A PKCS#8 `PrivateKeyInfo` of the `rsaEncryption` algorithm with three
    /// bytes standing in for the key, which only its structure is checked
    /// for.
    const KEY: &str = "-----BEGIN PRIVATE KEY-----\nMBcCAQAwDQYJKoZIhvcNAQEBBQAEA6q7zA==\n-----END PRIVATE KEY-----\n";
    /// The same structure for an elliptic-curve key.
    const EC_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMBUCAQAwCwYHKoZIzj0CAQUABAOqu8w=\n-----END PRIVATE KEY-----\n";
    const ENCRYPTED_KEY: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----\nZW5jcnlwdGVkLWJvZHk=\n\
                                 -----END ENCRYPTED PRIVATE KEY-----\n";

    fn descriptor() -> ConnectorDescriptor {
        SnowflakeConnector::descriptor()
    }

    /// Validates `pairs` as the library does: the descriptor, then the
    /// connector.
    fn parse(pairs: &[(&str, &str)]) -> Result<SnowflakeOptions, ConnectorError> {
        let options = ConnectionOptions::parse(
            &descriptor(),
            pairs
                .iter()
                .map(|(key, value)| ((*key).to_owned(), SecretString::new((*value).to_owned()))),
        )?;
        SnowflakeOptions::parse(&options)
    }

    fn with_base<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
        let mut pairs = vec![("account", "myorg-myaccount"), ("user", "ANALYTICS")];
        pairs.extend_from_slice(extra);
        pairs
    }

    fn driver_options(
        options: &SnowflakeOptions,
        timeout: Option<Duration>,
    ) -> Vec<(String, String)> {
        options
            .driver_options(timeout)
            .into_iter()
            .map(|(key, value)| {
                let key = match key {
                    OptionDatabase::Username => "username".to_owned(),
                    OptionDatabase::Password => "password".to_owned(),
                    OptionDatabase::Other(key) => key,
                    _ => panic!("no other option kind is passed"),
                };
                let AdbcOptionValue::String(value) = value else {
                    panic!("every option is text");
                };
                (key, value)
            })
            .collect()
    }

    fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .chain(&FIXED_DRIVER_OPTIONS)
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn a_password_becomes_snowflake_authentication() {
        let options = parse(&with_base(&[("password", PASSWORD_VALUE)])).unwrap();
        assert_eq!(
            driver_options(&options, None),
            pairs(&[
                ("adbc.snowflake.sql.account", "myorg-myaccount"),
                ("username", "ANALYTICS"),
                ("adbc.snowflake.sql.auth_type", "auth_snowflake"),
                ("password", PASSWORD_VALUE),
            ])
        );
        assert_eq!(options.database, None);
    }

    #[test]
    fn a_token_becomes_pat_authentication_with_the_optional_names() {
        let options = parse(&with_base(&[
            ("token", TOKEN_VALUE),
            ("warehouse", "ANALYTICS_WH"),
            ("role", "READER"),
            ("database", "SALES"),
        ]))
        .unwrap();
        assert_eq!(
            driver_options(&options, Some(Duration::from_secs(10))),
            pairs(&[
                ("adbc.snowflake.sql.account", "myorg-myaccount"),
                ("username", "ANALYTICS"),
                ("adbc.snowflake.sql.auth_type", "auth_pat"),
                ("adbc.snowflake.sql.client_option.auth_token", TOKEN_VALUE),
                ("adbc.snowflake.sql.warehouse", "ANALYTICS_WH"),
                ("adbc.snowflake.sql.role", "READER"),
                ("adbc.snowflake.sql.client_option.login_timeout", "10000ms"),
            ])
        );
        assert_eq!(options.database.as_deref(), Some("SALES"));
    }

    #[test]
    fn a_private_key_becomes_key_pair_authentication() {
        let options = parse(&with_base(&[("private_key", KEY)])).unwrap();
        assert_eq!(
            driver_options(&options, Some(Duration::from_micros(10))),
            pairs(&[
                ("adbc.snowflake.sql.account", "myorg-myaccount"),
                ("username", "ANALYTICS"),
                ("adbc.snowflake.sql.auth_type", "auth_jwt"),
                (
                    "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value",
                    KEY
                ),
                ("adbc.snowflake.sql.client_option.login_timeout", "1ms"),
            ])
        );
    }

    #[test]
    fn only_an_unencrypted_rsa_key_is_accepted() {
        let wrapped = format!("\n  {}", KEY.replace("MBcCAQAw", "MBcC\nAQAw"));
        assert!(parse(&with_base(&[("private_key", &wrapped)])).is_ok());
        for key in [
            EC_KEY,
            ENCRYPTED_KEY,
            "-----BEGIN RSA PRIVATE KEY-----\nMBcCAQAw\n-----END RSA PRIVATE KEY-----\n",
            "-----BEGIN PRIVATE KEY-----\nnot base64!\n-----END PRIVATE KEY-----\n",
            "-----BEGIN PRIVATE KEY-----\nMBcCAQAw\n-----END PRIVATE KEY-----\n",
            "-----BEGIN PRIVATE KEY-----\nMBcCAQAwDQYJKoZIhvcNAQEBBQAEA6q7zA==\n",
            "not a key",
        ] {
            let error = parse(&with_base(&[("private_key", key)])).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidSettings, "{key}");
            assert!(
                error.safe_message().contains("unencrypted PKCS#8 RSA"),
                "{}",
                error.safe_message()
            );
        }
    }

    #[test]
    fn der_lengths_of_every_form_are_read() {
        assert_eq!(
            der_element(&[0x30, 0x01, 0xAA, 0xBB], 0x30),
            Some((&[0xAA][..], &[0xBB][..]))
        );
        let long: Vec<u8> = [0x04, 0x81, 0x80].into_iter().chain([0; 0x80]).collect();
        assert_eq!(der_element(&long, 0x04).map(|(c, _)| c.len()), Some(0x80));
        assert_eq!(der_element(&[0x30, 0x02, 0xAA], 0x30), None);
        assert_eq!(der_element(&[0x30, 0x80], 0x30), None);
        assert_eq!(der_element(&[0x02, 0x00], 0x30), None);
    }

    #[test]
    fn authentication_must_be_exactly_one_method() {
        for (extra, named) in [
            (&[][..], "password"),
            (
                &[("password", PASSWORD_VALUE), ("token", TOKEN_VALUE)][..],
                "token",
            ),
            (&[("token", TOKEN_VALUE), ("private_key", KEY)][..], "token"),
            (
                &[("password", PASSWORD_VALUE), ("private_key", EC_KEY)][..],
                "private_key",
            ),
        ] {
            let error = parse(&with_base(extra)).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidSettings);
            assert!(!error.retryable());
            assert!(
                error.safe_message().contains(&format!("`{named}`")),
                "{}",
                error.safe_message()
            );
        }
    }

    #[test]
    fn malformed_options_are_invalid_settings_naming_the_option() {
        for (pairs, named) in [
            (
                vec![("account", "myorg-myaccount.snowflakecomputing.com")],
                "account",
            ),
            (vec![("account", "https://myorg-myaccount")], "account"),
            (vec![("account", "my account")], "account"),
            (vec![("account", "")], "account"),
            (vec![], "account"),
            (with_base(&[("user", "")]), "user"),
            (with_base(&[("warehouse", "")]), "warehouse"),
            (with_base(&[("role", "")]), "role"),
            (with_base(&[("database", "")]), "database"),
        ] {
            let mut pairs = pairs;
            if !pairs.iter().any(|(key, _)| *key == "user") {
                pairs.push(("user", "ANALYTICS"));
            }
            pairs.push(("password", PASSWORD_VALUE));
            let error = parse(&pairs).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidSettings);
            assert!(
                error.safe_message().contains(&format!("`{named}`")),
                "{}",
                error.safe_message()
            );
        }
        let error =
            parse(&[("account", "myorg-myaccount"), ("password", PASSWORD_VALUE)]).unwrap_err();
        assert!(error.safe_message().contains("user"), "{error}");
    }

    #[test]
    fn legacy_and_private_link_account_identifiers_are_accepted() {
        for account in [
            "xy12345",
            "xy12345.us-east-2.aws",
            "myorg-myaccount.privatelink",
            "MYORG_ACCOUNT",
        ] {
            assert!(
                parse(&[
                    ("account", account),
                    ("user", "u"),
                    ("password", PASSWORD_VALUE)
                ])
                .is_ok(),
                "{account}"
            );
        }
    }

    #[test]
    fn credentials_never_appear_in_errors_or_debug_output() {
        for extra in [
            &[("password", PASSWORD_VALUE)][..],
            &[("token", TOKEN_VALUE)][..],
            &[("private_key", KEY)][..],
        ] {
            let options = parse(&with_base(extra)).unwrap();
            let debug = format!("{options:?}");
            for value in [PASSWORD_VALUE, TOKEN_VALUE, KEY] {
                assert!(!debug.contains(value), "{debug}");
            }
        }
        for extra in [
            &[("password", PASSWORD_VALUE), ("token", TOKEN_VALUE)][..],
            &[("private_key", "secret-key-text")][..],
            &[("private_key", EC_KEY)][..],
        ] {
            let error = parse(&with_base(extra)).unwrap_err();
            for value in [PASSWORD_VALUE, TOKEN_VALUE, "secret-key-text", "MBUCAQAw"] {
                assert!(!error.safe_message().contains(value));
                assert!(!format!("{error:?}").contains(value));
            }
        }
    }

    #[test]
    fn secret_options_are_declared_secret() {
        let descriptor = descriptor();
        let secret = |key: &str| {
            descriptor
                .options
                .iter()
                .find(|option| option.key == key)
                .unwrap()
                .secret
        };
        for key in ["password", "token", "private_key"] {
            assert!(secret(key), "{key}");
        }
        for key in ["account", "user", "warehouse", "role", "database"] {
            assert!(!secret(key), "{key}");
        }
    }
}
