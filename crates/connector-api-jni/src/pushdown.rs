//! Pushdown planning and remote executions.
//!
//! `planPushdown` converts the C API's pushdown result to a Java
//! `PushdownResult` eagerly and frees it before returning, so Java never holds
//! a pushdown result: the plans are copied, and the remote execution, a handle
//! independent of the result (`pushdown_result_remote_execution`), passes to
//! a Java `RemoteExecution`, which frees it. Everything the C API returns is
//! owned by an [`Owned`] guard from the moment the call returns, so it is freed
//! exactly once on every path, and the remote execution only when it did not
//! reach Java.
//!
//! The Java `Session` and `RemoteExecution` guard their handles as
//! [`crate::handle`] describes, so these entry points receive only open
//! handles.

use std::{ptr, slice};

use jni::{
    Env, EnvUnowned, jni_sig, jni_str,
    objects::{JByteArray, JClass, JObject, JValue},
    sys::jlong,
};

use crate::{
    failure::{self, Failure, ReturnedError, ThrowConnectorException, api},
    ffi::{
        ScalardbAnalyticsConnectorApi, ScalardbAnalyticsConnectorBytes,
        ScalardbAnalyticsConnectorOwnedBytes, ScalardbAnalyticsConnectorPushdownResult,
        ScalardbAnalyticsConnectorRemoteExecution, ScalardbAnalyticsConnectorSession,
    },
    handle::{self, Owned},
};

/// `NativeMethods.planPushdown(long session, byte[] offeredPlan)`: calls
/// `plan_pushdown` and returns a `PushdownResult`.
///
/// A planned result's remote execution is taken last, after the plans were
/// copied, and becomes the Java object's; if the Java object cannot be made,
/// it is freed here instead.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_planPushdown<'local>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
    offered_plan: JByteArray<'local>,
) -> JObject<'local> {
    env.with_env(|env| -> Result<JObject<'local>, Failure> {
        let offered_plan = env.convert_byte_array(&offered_plan)?;
        let api = api()?;
        let mut result = ptr::null_mut();
        // SAFETY: Java passes an open session that is not closed during the
        // call, the plan outlives the call, and the output is writable.
        let error = unsafe {
            (api.plan_pushdown)(
                handle::from_java::<ScalardbAnalyticsConnectorSession>(session),
                borrowed(&offered_plan),
                &mut result,
            )
        };
        // Owned before the error is looked at, so that a result is freed
        // even if one came with an error, which the C API never does.
        let result = Owned::new(result, api.pushdown_result_free);
        ReturnedError::check(api, error)?;
        result.get("pushdown result")?;
        pushdown_result(env, api, result.as_ptr())
    })
    .resolve::<ThrowConnectorException>()
}

/// Converts a live pushdown result, which the caller frees.
fn pushdown_result<'local>(
    env: &mut Env<'local>,
    api: &'static ScalardbAnalyticsConnectorApi,
    result: *const ScalardbAnalyticsConnectorPushdownResult,
) -> Result<JObject<'local>, Failure> {
    // SAFETY (for each call on `result`): it is a live pushdown result, which
    // the caller frees only after this returns; the plans and the reason
    // live as long as it.
    if !unsafe { (api.pushdown_result_is_planned)(result) } {
        let reason = failure::text(unsafe { (api.pushdown_result_unsupported_reason)(result) })
            .ok_or_else(|| {
                Failure::Unexpected("an unsupported pushdown without a reason".into())
            })?;
        let reason = env.new_string(reason)?;
        return make(
            env,
            jni_str!("unsupported"),
            &jni_sig!("(Ljava/lang/String;)Lcom/scalar/db/analytics/connector/PushdownResult;"),
            &[JValue::Object(&reason)],
        );
    }
    let remote_plan = unsafe { bytes((api.pushdown_result_remote_plan)(result)) }?
        .ok_or_else(|| Failure::Unexpected("a planned pushdown without a remote plan".into()))?;
    let remote_plan = env.byte_array_from_slice(remote_plan)?;
    let local_plan: JObject<'_> = match unsafe { bytes((api.pushdown_result_local_plan)(result)) }?
    {
        Some(local_plan) => env.byte_array_from_slice(local_plan)?.into(),
        None => JObject::null(),
    };
    let mut remote_execution = ptr::null_mut();
    let error = unsafe { (api.pushdown_result_remote_execution)(result, &mut remote_execution) };
    let remote_execution = Owned::new(remote_execution, api.remote_execution_free);
    ReturnedError::check(api, error)?;
    remote_execution.get("remote execution of a planned pushdown")?;
    let planned = make(
        env,
        jni_str!("planned"),
        &jni_sig!("([B[BJ)Lcom/scalar/db/analytics/connector/PushdownResult;"),
        &[
            JValue::Object(&remote_plan),
            JValue::Object(&local_plan),
            JValue::Long(handle::to_java(remote_execution.as_ptr())),
        ],
    )?;
    // The Java object owns the remote execution now, and frees it.
    remote_execution.into_raw();
    Ok(planned)
}

/// Calls a static factory of `PushdownResult`.
fn make<'local>(
    env: &mut Env<'local>,
    name: &jni::strings::JNIStr,
    signature: &jni::signature::MethodSignature<'_, '_>,
    args: &[JValue<'_>],
) -> Result<JObject<'local>, Failure> {
    Ok(env
        .call_static_method(
            jni_str!("com/scalar/db/analytics/connector/PushdownResult"),
            name,
            signature,
            args,
        )?
        .l()?)
}

/// `NativeMethods.remoteExecutionEncode(long remoteExecution)`: calls
/// `remote_execution_encode` and returns the bytes as a `byte[]`, freeing the
/// C API's copy.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_remoteExecutionEncode<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    remote_execution: jlong,
) -> JByteArray<'local> {
    env.with_env(|env| -> Result<JByteArray<'local>, Failure> {
        let api = api()?;
        let mut encoded = ScalardbAnalyticsConnectorOwnedBytes {
            data: ptr::null_mut(),
            length: 0,
        };
        // SAFETY: Java passes an open handle that is not freed during the
        // call, and the output is writable.
        let error = unsafe {
            (api.remote_execution_encode)(
                handle::from_java::<ScalardbAnalyticsConnectorRemoteExecution>(remote_execution),
                &mut encoded,
            )
        };
        let encoded = OwnedBytes {
            bytes: encoded,
            api,
        };
        ReturnedError::check(api, error)?;
        if encoded.bytes.data.is_null() {
            return Err(Failure::Unexpected("no encoded remote execution".into()));
        }
        // SAFETY: the bytes the C API returned are `length` bytes, live until
        // `encoded` frees them.
        let view = unsafe { slice::from_raw_parts(encoded.bytes.data, encoded.bytes.length) };
        Ok(env.byte_array_from_slice(view)?)
    })
    .resolve::<ThrowConnectorException>()
}

/// Bytes the C API returned, freed with `owned_bytes_free` once when dropped.
struct OwnedBytes {
    bytes: ScalardbAnalyticsConnectorOwnedBytes,
    api: &'static ScalardbAnalyticsConnectorApi,
}

impl Drop for OwnedBytes {
    fn drop(&mut self) {
        // Bytes that were never written stay null and are not passed back.
        if !self.bytes.data.is_null() {
            // SAFETY: the bytes came from this C API and are freed only here.
            unsafe {
                (self.api.owned_bytes_free)(ScalardbAnalyticsConnectorOwnedBytes {
                    data: self.bytes.data,
                    length: self.bytes.length,
                })
            }
        }
    }
}

/// `NativeMethods.remoteExecutionRestore(long session, byte[] encoded)`:
/// calls `remote_execution_restore` and returns the handle.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_remoteExecutionRestore<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
    encoded: JByteArray<'local>,
) -> jlong {
    env.with_env(|env| -> Result<jlong, Failure> {
        let encoded = env.convert_byte_array(&encoded)?;
        let api = api()?;
        let mut remote_execution = ptr::null_mut();
        // SAFETY: Java passes an open session that is not closed during the
        // call, the bytes outlive the call, and the output is writable.
        let error = unsafe {
            (api.remote_execution_restore)(
                handle::from_java::<ScalardbAnalyticsConnectorSession>(session),
                borrowed(&encoded),
                &mut remote_execution,
            )
        };
        let remote_execution = Owned::new(remote_execution, api.remote_execution_free);
        ReturnedError::check(api, error)?;
        remote_execution.get("restored remote execution")?;
        Ok(handle::to_java(remote_execution.into_raw()))
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.remoteExecutionFree(long remoteExecution)`: calls
/// `remote_execution_free`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_remoteExecutionFree<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    remote_execution: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle once, with no other call running
        // on it, and never uses it afterwards.
        unsafe {
            (api.remote_execution_free)(handle::from_java::<
                ScalardbAnalyticsConnectorRemoteExecution,
            >(remote_execution))
        };
        Ok(())
    })
    .resolve::<ThrowConnectorException>()
}

/// Input bytes borrowed for one call.
fn borrowed(bytes: &[u8]) -> ScalardbAnalyticsConnectorBytes {
    ScalardbAnalyticsConnectorBytes {
        data: bytes.as_ptr(),
        length: bytes.len(),
    }
}

/// Reads C API output bytes; absent bytes, with a null `data`, are `None`.
///
/// # Safety
///
/// Present bytes are `length` readable bytes that outlive the returned slice.
unsafe fn bytes<'a>(bytes: ScalardbAnalyticsConnectorBytes) -> Result<Option<&'a [u8]>, Failure> {
    if bytes.data.is_null() {
        return if bytes.length == 0 {
            Ok(None)
        } else {
            Err(Failure::Unexpected("absent bytes with a length".into()))
        };
    }
    // SAFETY: the caller's guarantee.
    Ok(Some(unsafe {
        slice::from_raw_parts(bytes.data, bytes.length)
    }))
}
