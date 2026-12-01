//! The Snowflake Connector through the C ABI, when the `snowflake` feature
//! builds it into the library.
//!
//! No account or driver is needed: the test checks the static information
//! and that opening a Data Source validates its options before the driver is
//! loaded.

#![cfg(feature = "snowflake")]

mod support;

use connector_api::abi::*;
use serde_json::Value;
use support::*;

const TOKEN: &str = "snowflake-connector-test-secret";

#[test]
fn the_snowflake_connector_is_described_and_validates_its_options() {
    let information: Value =
        serde_json::from_str(&read_string((api().static_information)()).unwrap()).unwrap();
    let snowflake = information["connectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|connector| connector["name"] == "snowflake")
        .expect("the static information lists the Snowflake Connector");
    assert_eq!(snowflake["connectors"][0], "snowflake");
    assert_eq!(snowflake["data_source_access"]["form"], "adbc");
    assert_eq!(
        snowflake["data_source_access"]["driver"],
        "adbc_driver_snowflake"
    );
    let option = |key: &str| {
        snowflake["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|option| option["key"] == key)
            .unwrap()
            .clone()
    };
    for key in ["password", "token", "private_key", "private_key_password"] {
        assert_eq!(option(key)["secret"], true, "{key}");
    }
    assert_eq!(option("account")["required"], true);
    assert_eq!(option("user")["required"], true);
    assert_eq!(option("warehouse")["required"], false);
    assert!(snowflake["source_metadata_schema"].is_object());

    initialize();
    let base = [("account", "myorg-myaccount"), ("user", "ANALYTICS")];
    let error = DataSource::open_connector(
        "snowflake",
        &[base[0], base[1], ("token", TOKEN), ("password", TOKEN)],
    )
    .err()
    .expect("two authentications are refused");
    assert_eq!(
        error.kind,
        ScalardbAnalyticsConnectorErrorKind::InvalidSettings
    );
    assert!(error.message.contains("`token`"), "{}", error.message);
    assert!(!error.message.contains(TOKEN));

    // The library has no ADBC driver directory, so valid options reach the
    // driver's loading, which fails.
    let error = DataSource::open_connector("snowflake", &[base[0], base[1], ("token", TOKEN)])
        .err()
        .expect("no driver is installed");
    assert_eq!(
        error.kind,
        ScalardbAnalyticsConnectorErrorKind::InvalidSettings
    );
    assert!(error.message.contains("driver"), "{}", error.message);
    assert!(!error.message.contains(TOKEN));
}
