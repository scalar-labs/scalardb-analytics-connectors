//! Opening and closing Data Sources.
//!
//! The Java `DataSource` holds the handle and guards it as [`crate::handle`]
//! describes, so these entry points receive only open handles.

use std::ptr;

use jni::{
    EnvUnowned,
    objects::{JByteArray, JClass, JObjectArray, JString},
    sys::jlong,
};

use crate::{
    failure::{Failure, ReturnedError, ThrowConnectorException, api},
    ffi::{ScalardbAnalyticsConnectorDataSource, ScalardbAnalyticsConnectorOption},
    handle::{self, SecretText},
};

/// `NativeMethods.dataSourceOpen(String connector, String[] optionKeys, byte[][] optionValues, long connectionTimeoutMilliseconds)`:
/// calls `data_source_open` and returns the handle.
///
/// Option `i` is `optionKeys[i]` with the UTF-8 value `optionValues[i]`; the
/// arrays have the same length. A timeout of 0 sets no limit. The values may
/// be secrets ("Connection settings and credentials" in the connector
/// contract): they are erased here after the call, and an error names only
/// their key.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_dataSourceOpen<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    connector: JString<'local>,
    option_keys: JObjectArray<'local, JString<'local>>,
    option_values: JObjectArray<'local, JByteArray<'local>>,
    connection_timeout_milliseconds: jlong,
) -> jlong {
    env.with_env(|env| -> Result<jlong, Failure> {
        let connector = handle::text(env, &connector, "the Connector name")?;
        let count = option_keys.len(env)?;
        let mut keys = Vec::with_capacity(count);
        let mut values = Vec::with_capacity(count);
        for index in 0..count {
            // One local frame per option, so that any number of options fits.
            let (key, value) = env.with_local_frame(2, |env| -> Result<_, Failure> {
                let key = option_keys.get_element(env, index)?;
                let key = handle::text(env, &key, "an option key")?;
                let value = option_values.get_element(env, index)?;
                // The key is not secret, so it names the value.
                let name = format!("the value of option `{}`", key.to_string_lossy());
                Ok((key, SecretText::read(env, &value, &name)?))
            })?;
            keys.push(key);
            values.push(value);
        }
        let options: Vec<ScalardbAnalyticsConnectorOption> = keys
            .iter()
            .zip(&values)
            .map(|(key, value)| ScalardbAnalyticsConnectorOption {
                key: key.as_ptr(),
                value: value.as_ptr(),
            })
            .collect();
        let api = api()?;
        let mut data_source = ptr::null_mut();
        // SAFETY: the name and the options, with the text they point to,
        // outlive the call, and the output is writable.
        ReturnedError::check(api, unsafe {
            (api.data_source_open)(
                connector.as_ptr(),
                options.as_ptr(),
                options.len(),
                connection_timeout_milliseconds as u64,
                &mut data_source,
            )
        })?;
        Ok(handle::to_java(data_source))
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.dataSourceClose(long dataSource)`: calls `data_source_close`.
///
/// Sessions still open stay safe to call and close; their calls return
/// `invalid state` ("Units and concurrency" in the connector contract).
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_dataSourceClose<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    data_source: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle once, with no other call running
        // on it, and never uses it afterwards.
        unsafe {
            (api.data_source_close)(handle::from_java::<ScalardbAnalyticsConnectorDataSource>(
                data_source,
            ))
        };
        Ok(())
    })
    .resolve::<ThrowConnectorException>()
}
