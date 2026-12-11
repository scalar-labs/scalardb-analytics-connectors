//! Opening and closing sessions.
//!
//! The Java `DataSource` and `Session` hold the handles and guard them as
//! [`crate::handle`] describes, so these entry points receive only open
//! handles.

use std::ptr;

use jni::{EnvUnowned, objects::JClass, sys::jlong};

use crate::{
    failure::{Failure, ReturnedError, ThrowConnectorException, api},
    ffi::{ScalardbAnalyticsConnectorDataSource, ScalardbAnalyticsConnectorSession},
    handle,
};

/// `NativeMethods.sessionOpen(long dataSource)`: calls `session_open` and
/// returns the handle.
///
/// A Data Source may open sessions from several threads at once ("Units and
/// concurrency" in the connector contract), so this runs under the shared
/// side of the Data Source's guard.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_sessionOpen<'local>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    data_source: jlong,
) -> jlong {
    env.with_env(|_| -> Result<jlong, Failure> {
        let api = api()?;
        let mut session = ptr::null_mut();
        // SAFETY: Java passes an open handle that is not closed during the
        // call, and the output is writable.
        ReturnedError::check(api, unsafe {
            (api.session_open)(
                handle::from_java::<ScalardbAnalyticsConnectorDataSource>(data_source),
                &mut session,
            )
        })?;
        Ok(handle::to_java(session))
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.sessionClose(long session)`: calls `session_close`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_sessionClose<'local>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle once, with no other call running
        // on it, and never uses it afterwards.
        unsafe {
            (api.session_close)(handle::from_java::<ScalardbAnalyticsConnectorSession>(
                session,
            ))
        };
        Ok(())
    })
    .resolve::<ThrowConnectorException>()
}
