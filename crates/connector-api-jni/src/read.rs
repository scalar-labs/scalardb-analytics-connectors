//! Reads: starting one into the caller's `ArrowArrayStream`, and its
//! operation.
//!
//! The Java caller allocates the `ArrowArrayStream` and passes its address.
//! The stream is handed over as follows:
//!
//! - The structure must be released (`release` null), as a newly allocated
//!   one is, so that `read_start` never overwrites, and leaks, a live stream.
//! - When `readStart` returns, the structure holds the read's stream, which
//!   belongs to the caller; its consumer releases it once through its
//!   `release` callback. This library never touches it again.
//! - When `readStart` throws, it leaves nothing to release: a structure given
//!   released stays released. A function that fails writes none of its
//!   outputs (the header's conventions), but whatever a failing call of a
//!   misbehaving library wrote is released here, and so is the stream of a
//!   read whose operation cannot reach Java, whose operation is then closed. A
//!   structure given with a live stream is refused and left as it is.
//!
//! Pulls do not pass through this library: the caller's Arrow implementation
//! calls the stream's callbacks directly. Closing the operation, its session,
//! or its Data Source while the stream is open is safe, and the stream's next
//! pull fails with `invalid state` ("Units and concurrency" in the connector
//! contract; `operation_close` and `session_close` in the header).
//!
//! The Java `Operation` guards its handle as [`crate::handle`] describes:
//! `operation_cancel` and `operation_error` run under the shared side of its
//! guard and `operation_close` under the exclusive side, so the error that
//! `operation_error` returns, which lives until the operation is closed, is
//! converted before any close.

use std::{mem, ptr};

use jni::{
    EnvUnowned,
    objects::{JClass, JThrowable},
    sys::jlong,
};

use crate::{
    failure::{self, Failure, ReturnedError, ThrowConnectorException, api},
    ffi::{
        ArrowArrayStream, ScalardbAnalyticsConnectorApi, ScalardbAnalyticsConnectorOperation,
        ScalardbAnalyticsConnectorRemoteExecution, ScalardbAnalyticsConnectorSession,
    },
    handle,
};

/// `NativeMethods.readStart(long session, long remoteExecution, long timeoutMilliseconds, long stream)`:
/// calls `read_start` with the `ArrowArrayStream` at the address `stream` and
/// returns the operation handle.
///
/// Java passes open handles, held open for the call, a nonzero address, and a
/// timeout that is not negative; 0 sets no limit.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_readStart<'local>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
    remote_execution: jlong,
    timeout_milliseconds: jlong,
    stream: jlong,
) -> jlong {
    env.with_env(|_| -> Result<jlong, Failure> {
        let stream = stream_at(stream)?;
        // SAFETY: the caller gives the address of an `ArrowArrayStream` it
        // owns and does not use during the call.
        if unsafe { (*stream).release }.is_some() {
            return Err(Failure::InvalidRequest(
                "the ArrowArrayStream to read into holds a stream that is not released".into(),
            ));
        }
        let api = api()?;
        let mut started = Started {
            api,
            operation: ptr::null_mut(),
            stream,
        };
        // SAFETY: Java passes open handles that are not closed during the
        // call, and both outputs are writable.
        let error = unsafe {
            (api.read_start)(
                handle::from_java::<ScalardbAnalyticsConnectorSession>(session),
                handle::from_java::<ScalardbAnalyticsConnectorRemoteExecution>(remote_execution),
                timeout_milliseconds as u64,
                &mut started.operation,
                stream,
            )
        };
        ReturnedError::check(api, error)?;
        if started.operation.is_null() {
            return Err(Failure::Unexpected("a read without an operation".into()));
        }
        // SAFETY: as above; the call succeeded, so it wrote the stream.
        if unsafe { (*stream).release }.is_none() {
            return Err(Failure::Unexpected("a read without a stream".into()));
        }
        Ok(handle::to_java(started.hand_over()))
    })
    .resolve::<ThrowConnectorException>()
}

/// What a `read_start` call returned, released and closed when dropped unless
/// handed over to Java: the stream first, as a child is released before its
/// parent ("Units and concurrency" in the connector contract).
struct Started {
    api: &'static ScalardbAnalyticsConnectorApi,
    operation: *mut ScalardbAnalyticsConnectorOperation,
    stream: *mut ArrowArrayStream,
}

impl Started {
    /// Hands the operation to Java and the stream to the caller.
    fn hand_over(self) -> *mut ScalardbAnalyticsConnectorOperation {
        let operation = self.operation;
        mem::forget(self);
        operation
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        // SAFETY: the stream is the caller's structure, which holds nothing
        // or what `read_start` wrote; the operation is null or was returned by
        // `read_start` and is closed only here.
        unsafe {
            release(self.stream);
            (self.api.operation_close)(self.operation);
        }
    }
}

/// `NativeMethods.streamRelease(long stream)`: releases the `ArrowArrayStream`
/// at the address `stream` if it is live, for a read whose operation could
/// not be handed to its caller.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_streamRelease<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    stream: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let stream = stream_at(stream)?;
        // SAFETY: Java passes the address of the structure that `readStart`
        // wrote, which nothing else uses.
        unsafe { release(stream) };
        Ok(())
    })
    .resolve::<ThrowConnectorException>()
}

/// Returns the `ArrowArrayStream` at a Java address, checking what can be
/// checked of it: that it is not null and is aligned.
fn stream_at(address: jlong) -> Result<*mut ArrowArrayStream, Failure> {
    let stream = address as usize as *mut ArrowArrayStream;
    if stream.is_null() || !stream.is_aligned() {
        return Err(Failure::InvalidRequest(format!(
            "the ArrowArrayStream address {address:#x} is not a structure's"
        )));
    }
    Ok(stream)
}

/// Releases a live stream through its `release` callback and leaves it
/// released; a released stream is left as it is.
///
/// # Safety
///
/// `stream` points to an `ArrowArrayStream` that is released or live, and
/// that nothing else uses during the call.
unsafe fn release(stream: *mut ArrowArrayStream) {
    // SAFETY: the caller's guarantee.
    if let Some(release) = unsafe { (*stream).release } {
        // SAFETY: the stream is live and released once, here. The callback
        // marks it released; it is marked again for one that does not.
        unsafe {
            release(stream);
            (*stream).release = None;
        }
    }
}

/// `NativeMethods.operationCancel(long operation)`: calls `operation_cancel`.
///
/// Any thread may cancel, including while another pulls the stream
/// ("Cancellation and timeouts" in the connector contract).
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_operationCancel<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    operation: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle that is not closed during the
        // call.
        ReturnedError::check(api, unsafe {
            (api.operation_cancel)(handle::from_java::<ScalardbAnalyticsConnectorOperation>(
                operation,
            ))
        })
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.operationError(long operation)`: calls `operation_error`
/// and returns a `ConnectorException` copied from the error, or null.
///
/// The error stays the operation's, which frees it when closed.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_operationError<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    operation: jlong,
) -> JThrowable<'local> {
    env.with_env(|env| -> Result<JThrowable<'local>, Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle that is not closed during the
        // call.
        let error = unsafe {
            (api.operation_error)(handle::from_java::<ScalardbAnalyticsConnectorOperation>(
                operation,
            ))
        };
        if error.is_null() {
            return Ok(JThrowable::null());
        }
        // SAFETY: the error lives until the operation is closed, which does
        // not happen during the call.
        Ok(unsafe { failure::connector_exception(env, error) }?)
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.operationClose(long operation)`: calls `operation_close`.
///
/// A stream still held by the caller fails its next pull with
/// `invalid state`, and is still released by its consumer.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_operationClose<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    operation: jlong,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        // SAFETY: Java passes an open handle once, with no other call running
        // on it, and never uses it afterwards.
        unsafe {
            (api.operation_close)(handle::from_java::<ScalardbAnalyticsConnectorOperation>(
                operation,
            ))
        };
        Ok(())
    })
    .resolve::<ThrowConnectorException>()
}
