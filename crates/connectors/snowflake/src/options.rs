//! The connection options, their validation, and the ADBC driver options
//! built from them.
//!
//! [`SnowflakeOptions::driver_options`] is the one place that knows the
//! driver's option names; another ADBC driver changes only that function.

use std::time::Duration;

use adbc_core::options::{OptionDatabase, OptionValue as AdbcOptionValue};
use connector_sdk::{
    ConnectionOptions, ConnectorError, ErrorKind, OptionDescriptor, OptionValue, OptionValueType,
    SecretString,
};

const ACCOUNT: &str = "account";
const USER: &str = "user";
const PASSWORD: &str = "password";
const TOKEN: &str = "token";
const PRIVATE_KEY: &str = "private_key";
const PRIVATE_KEY_PASSWORD: &str = "private_key_password";
const WAREHOUSE: &str = "warehouse";
const ROLE: &str = "role";
const DATABASE: &str = "database";

/// The domain of Snowflake's host names, which an account identifier does
/// not include.
const HOST_DOMAIN: &str = ".snowflakecomputing.com";

/// The PEM labels of a PKCS#8 private key, unencrypted and encrypted, which
/// the driver reads.
const PKCS8_LABEL: &str = "-----BEGIN PRIVATE KEY-----";
const ENCRYPTED_PKCS8_LABEL: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----";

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
            "PKCS#8 private key in PEM, for key-pair authentication. Give exactly one of \
             password, token, or private_key.",
        ),
        option(
            PRIVATE_KEY_PASSWORD,
            true,
            false,
            "Passphrase of an encrypted private_key.",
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
    /// Key-pair authentication: a PKCS#8 private key in PEM, and the
    /// passphrase of an encrypted one.
    KeyPair {
        private_key: SecretString,
        password: Option<SecretString>,
    },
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
            Authentication::KeyPair {
                private_key,
                password,
            } => {
                options.push(option("adbc.snowflake.sql.auth_type", "auth_jwt"));
                options.push(option(
                    "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value",
                    private_key.expose(),
                ));
                if let Some(password) = password {
                    options.push(option(
                        "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password",
                        password.expose(),
                    ));
                }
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
/// a private key with its optional passphrase.
fn authentication(options: &ConnectionOptions) -> Result<Authentication, ConnectorError> {
    let password = secret(options, PASSWORD);
    let token = secret(options, TOKEN);
    let private_key = secret(options, PRIVATE_KEY);
    let key_password = secret(options, PRIVATE_KEY_PASSWORD);
    let given = [&password, &token, &private_key]
        .iter()
        .filter(|value| value.is_some())
        .count();
    if given != 1 {
        return Err(invalid(format!(
            "exactly one of the options `{PASSWORD}`, `{TOKEN}`, and `{PRIVATE_KEY}` is required"
        )));
    }
    if key_password.is_some() && private_key.is_none() {
        return Err(invalid(format!(
            "option `{PRIVATE_KEY_PASSWORD}` is only accepted with `{PRIVATE_KEY}`"
        )));
    }
    Ok(match (password, token, private_key) {
        (Some(password), _, _) => Authentication::Password(password),
        (_, Some(token), _) => Authentication::Token(token),
        (_, _, Some(private_key)) => {
            let pem = private_key.expose().trim_start();
            let encrypted = pem.starts_with(ENCRYPTED_PKCS8_LABEL);
            if !encrypted && !pem.starts_with(PKCS8_LABEL) {
                return Err(invalid(format!(
                    "option `{PRIVATE_KEY}` must be a PKCS#8 private key in PEM, beginning \
                     with `{PKCS8_LABEL}` or `{ENCRYPTED_PKCS8_LABEL}`"
                )));
            }
            if encrypted && key_password.is_none() {
                return Err(invalid(format!(
                    "option `{PRIVATE_KEY_PASSWORD}` is required with an encrypted \
                     `{PRIVATE_KEY}`"
                )));
            }
            Authentication::KeyPair {
                private_key,
                password: key_password,
            }
        }
        (None, None, None) => unreachable!("exactly one authentication is given"),
    })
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
    const KEY: &str =
        "-----BEGIN PRIVATE KEY-----\nc2VjcmV0LWtleS1ib2R5\n-----END PRIVATE KEY-----\n";
    const ENCRYPTED_KEY: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----\nZW5jcnlwdGVkLWJvZHk=\n\
                                 -----END ENCRYPTED PRIVATE KEY-----\n";
    const KEY_PASSWORD: &str = "key-passphrase-secret";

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
        let options = parse(&with_base(&[
            ("private_key", ENCRYPTED_KEY),
            ("private_key_password", KEY_PASSWORD),
        ]))
        .unwrap();
        let driver_options = driver_options(&options, None);
        assert!(driver_options.contains(&(
            "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password".to_owned(),
            KEY_PASSWORD.to_owned()
        )));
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
                &[
                    ("password", PASSWORD_VALUE),
                    ("private_key_password", KEY_PASSWORD),
                ][..],
                "private_key_password",
            ),
            (
                &[("private_key", ENCRYPTED_KEY)][..],
                "private_key_password",
            ),
            (
                &[("private_key", "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n")][..],
                "private_key",
            ),
            (&[("private_key", "not a key")][..], "private_key"),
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
            &[
                ("private_key", ENCRYPTED_KEY),
                ("private_key_password", KEY_PASSWORD),
            ][..],
        ] {
            let options = parse(&with_base(extra)).unwrap();
            let debug = format!("{options:?}");
            for value in [PASSWORD_VALUE, TOKEN_VALUE, ENCRYPTED_KEY, KEY_PASSWORD] {
                assert!(!debug.contains(value), "{debug}");
            }
        }
        for extra in [
            &[("password", PASSWORD_VALUE), ("token", TOKEN_VALUE)][..],
            &[("private_key", "secret-key-text")][..],
            &[
                ("token", TOKEN_VALUE),
                ("private_key_password", KEY_PASSWORD),
            ][..],
        ] {
            let error = parse(&with_base(extra)).unwrap_err();
            for value in [PASSWORD_VALUE, TOKEN_VALUE, "secret-key-text", KEY_PASSWORD] {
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
        for key in ["password", "token", "private_key", "private_key_password"] {
            assert!(secret(key), "{key}");
        }
        for key in ["account", "user", "warehouse", "role", "database"] {
            assert!(!secret(key), "{key}");
        }
    }
}
