//! Cancellations of metadata requests.
//!
//! The Java `Cancellation` holds the handle and guards it as
//! [`crate::handle`] describes: requests given it and `cancel` run under the
//! shared side of its guard, and `free` under the exclusive side, because
//! `cancellation_free` requires that no request runs with it.

use std::ptr;

use jni::{EnvUnowned, objects::JClass, sys::jlong};

use crate::{
    failure::{Failure, ReturnedError, ThrowConnectorException, api},
    ffi::ScalardbAnalyticsConnectorCancellation,
    handle,
};

/// `NativeMethods.cancellationCreate()`: calls `cancellation_create` and
/// returns the handle.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_cancellationCreate<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
) -> jlong {
    env.with_env(|_| -> Result<jlong, Failure> {
        let api = api()?;
        let mut cancellation = ptr::null_mut();
        // SAFETY: the output is writable.
        ReturnedError::check(api, unsafe { (api.cancellation_create)(&mut cancellation) })?;
        Ok(handle::to_java(cancellation))
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.cancellationCancel(long cancellation)`: calls
/// `cancellation_cancel`.
///
/// Any thread may cancel, including while a request runs with the
/// cancellation ("Cancellation and timeouts" in the connector contract).
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_cancellationCancel<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    cancellation: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle that is not freed during the
        // call.
        ReturnedError::check(api, unsafe {
            (api.cancellation_cancel)(handle::from_java::<ScalardbAnalyticsConnectorCancellation>(
                cancellation,
            ))
        })
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.cancellationFree(long cancellation)`: calls
/// `cancellation_free`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_cancellationFree<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    cancellation: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle once, with no request or cancel
        // running with it, and never uses it afterwards.
        unsafe {
            (api.cancellation_free)(handle::from_java::<ScalardbAnalyticsConnectorCancellation>(
                cancellation,
            ))
        };
        Ok(())
    })
    .resolve::<ThrowConnectorException>()
}
