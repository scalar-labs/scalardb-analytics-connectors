//! How an entry point fails, and the Java exception each failure throws.
//!
//! | Failure | Java exception |
//! | --- | --- |
//! | An error returned by the C API | `ConnectorException` with the error's kind, retry flag, message, and Data Source code and message |
//! | An input the C API cannot receive | `ConnectorException` of kind `INVALID_REQUEST` |
//! | A call before `libconnector_api` is opened | `ConnectorException` of kind `INVALID_STATE` |
//! | A `libconnector_api` file that cannot be used | `UnsatisfiedLinkError` |
//! | A second opening of `libconnector_api` | `IllegalStateException` |
//! | A C API output outside the header's rules, such as an unknown state or error kind | `ConnectorException` of kind `INTERNAL` |
//! | A JNI call that raised a Java exception | That exception |
//! | Another JNI failure, or a panic | `ConnectorException` of kind `INTERNAL` |
//!
//! The kind crosses as the C enumeration's value, which the Java `ErrorKind`
//! constants carry.

use std::{
    any::Any,
    panic::{self, AssertUnwindSafe},
    slice,
};

use jni::{
    Env,
    errors::ErrorPolicy,
    jni_sig, jni_str,
    objects::{JObject, JThrowable, JValue},
    strings::JNIString,
};

use crate::{
    ffi::{
        ScalardbAnalyticsConnectorApi, ScalardbAnalyticsConnectorError,
        ScalardbAnalyticsConnectorErrorKind, ScalardbAnalyticsConnectorString,
    },
    loader::{self, OpenError},
};

/// Why an entry point failed.
pub(crate) enum Failure {
    /// The C API returned an error.
    Connector(ReturnedError),
    /// A Java argument cannot be passed to the C API, such as text containing
    /// U+0000; the message names the argument.
    InvalidRequest(String),
    /// A C API function was called before `libconnector_api` was opened.
    NotOpen,
    /// `libconnector_api` could not be opened.
    Open(OpenError),
    /// A C API output breaks the header's rules, such as a state outside its
    /// constants, which "Metadata structures" in the connector contract
    /// calls a newer contract; the message describes it after "returned".
    Unexpected(String),
    /// A JNI call failed.
    Jni(jni::errors::Error),
}

impl From<OpenError> for Failure {
    fn from(error: OpenError) -> Self {
        Self::Open(error)
    }
}

/// Returns the C API of the opened `libconnector_api`.
pub(crate) fn api() -> Result<&'static ScalardbAnalyticsConnectorApi, Failure> {
    loader::api().ok_or(Failure::NotOpen)
}

impl From<jni::errors::Error> for Failure {
    fn from(error: jni::errors::Error) -> Self {
        Self::Jni(error)
    }
}

/// An error returned by a C API function, freed with `error_free` when dropped.
pub(crate) struct ReturnedError {
    error: *mut ScalardbAnalyticsConnectorError,
    api: &'static ScalardbAnalyticsConnectorApi,
}

impl ReturnedError {
    /// Converts the result of a function of `api`: null on success, or an
    /// error the caller owns.
    pub(crate) fn check(
        api: &'static ScalardbAnalyticsConnectorApi,
        error: *mut ScalardbAnalyticsConnectorError,
    ) -> Result<(), Failure> {
        if error.is_null() {
            Ok(())
        } else {
            Err(Failure::Connector(Self { error, api }))
        }
    }
}

impl Drop for ReturnedError {
    fn drop(&mut self) {
        // SAFETY: the error was returned by this C API and is freed only here.
        unsafe { (self.api.error_free)(self.error) }
    }
}

/// The error policy of every entry point: throws the Java exception for a
/// failure, unless one is already pending, and returns the default value.
pub(crate) struct ThrowConnectorException;

impl<T: Default> ErrorPolicy<T, Failure> for ThrowConnectorException {
    type Captures<'unowned_env_local: 'native_method, 'native_method> = ();

    fn on_error<'unowned_env_local: 'native_method, 'native_method>(
        env: &mut Env<'unowned_env_local>,
        _captures: &mut (),
        failure: Failure,
    ) -> jni::errors::Result<T> {
        if !env.exception_check() {
            match &failure {
                Failure::Connector(returned) => {
                    // SAFETY: the error is live until `returned` is dropped.
                    let exception = unsafe { connector_exception(env, returned.error) }?;
                    raised(env.throw(exception))?;
                }
                Failure::InvalidRequest(message) => throw(
                    env,
                    ScalardbAnalyticsConnectorErrorKind::InvalidRequest as i32,
                    false,
                    message,
                    None,
                    None,
                )?,
                Failure::NotOpen => throw(
                    env,
                    ScalardbAnalyticsConnectorErrorKind::InvalidState as i32,
                    false,
                    "libconnector_api is not opened; load the binding with ConnectorLibrary",
                    None,
                    None,
                )?,
                Failure::Open(OpenError::AlreadyOpen) => throw_new(
                    env,
                    jni_str!("java/lang/IllegalStateException"),
                    "libconnector_api is already opened in this process",
                )?,
                Failure::Open(OpenError::Unusable(reason)) => throw_new(
                    env,
                    jni_str!("java/lang/UnsatisfiedLinkError"),
                    &format!("cannot use the connector library {reason}"),
                )?,
                Failure::Unexpected(output) => throw(
                    env,
                    ScalardbAnalyticsConnectorErrorKind::Internal as i32,
                    false,
                    &format!("the connector library returned {output}"),
                    None,
                    None,
                )?,
                Failure::Jni(error) => throw(
                    env,
                    ScalardbAnalyticsConnectorErrorKind::Internal as i32,
                    false,
                    &format!("a JNI call of the Java binding failed: {error}"),
                    None,
                    None,
                )?,
            }
        }
        Ok(T::default())
    }

    fn on_panic<'unowned_env_local: 'native_method, 'native_method>(
        env: &mut Env<'unowned_env_local>,
        _captures: &mut (),
        payload: Box<dyn Any + Send + 'static>,
    ) -> jni::errors::Result<T> {
        // The payload's text is not included: like a connector panic's, it
        // may contain anything. Dropping a payload may itself panic.
        if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            std::mem::forget(payload);
        }
        if !env.exception_check() {
            throw(
                env,
                ScalardbAnalyticsConnectorErrorKind::Internal as i32,
                false,
                "the Java binding panicked",
                None,
                None,
            )?;
        }
        Ok(T::default())
    }
}

/// Makes the `ConnectorException` of a C API error, which stays the caller's.
///
/// # Safety
///
/// `error` points to a live error, such as one a function returned or an
/// operation's error, and stays live during the call.
pub(crate) unsafe fn connector_exception<'local>(
    env: &mut Env<'local>,
    error: *const ScalardbAnalyticsConnectorError,
) -> jni::errors::Result<JThrowable<'local>> {
    // SAFETY: the caller's guarantee.
    let view = unsafe { &*error };
    // The kind is read as an integer rather than as the Rust enumeration, for
    // which a value this library does not declare would be undefined
    // behaviour. A C enumeration is an `int`.
    // SAFETY: as above.
    let kind = unsafe { (&raw const (*error).kind).cast::<i32>().read() };
    // The header's kinds are numbered without gaps. Another value is a newer
    // contract, as for the metadata structures, so the error becomes an
    // `internal` one; its texts, which belong to an unknown kind, are left out.
    if !(ScalardbAnalyticsConnectorErrorKind::InvalidSettings as i32
        ..=ScalardbAnalyticsConnectorErrorKind::Internal as i32)
        .contains(&kind)
    {
        return new_connector_exception(
            env,
            ScalardbAnalyticsConnectorErrorKind::Internal as i32,
            false,
            &format!("the connector library returned an unknown error kind {kind}"),
            None,
            None,
        );
    }
    new_connector_exception(
        env,
        kind,
        view.retryable,
        &text(view.message).unwrap_or_default(),
        text(view.data_source_code).as_deref(),
        text(view.data_source_message).as_deref(),
    )
}

/// Throws a `ConnectorException`.
fn throw(
    env: &mut Env<'_>,
    kind: i32,
    retryable: bool,
    message: &str,
    data_source_code: Option<&str>,
    data_source_message: Option<&str>,
) -> jni::errors::Result<()> {
    let exception = new_connector_exception(
        env,
        kind,
        retryable,
        message,
        data_source_code,
        data_source_message,
    )?;
    raised(env.throw(exception))
}

/// Makes a `ConnectorException` through its package-private constructor.
fn new_connector_exception<'local>(
    env: &mut Env<'local>,
    kind: i32,
    retryable: bool,
    message: &str,
    data_source_code: Option<&str>,
    data_source_message: Option<&str>,
) -> jni::errors::Result<JThrowable<'local>> {
    let message = env.new_string(message)?;
    let data_source_code = optional_string(env, data_source_code)?;
    let data_source_message = optional_string(env, data_source_message)?;
    let exception = env.new_object(
        jni_str!("com/scalar/db/analytics/connector/ConnectorException"),
        jni_sig!("(IZLjava/lang/String;Ljava/lang/String;Ljava/lang/String;)V"),
        &[
            JValue::Int(kind),
            JValue::Bool(retryable),
            JValue::Object(&message),
            JValue::Object(&data_source_code),
            JValue::Object(&data_source_message),
        ],
    )?;
    env.cast_local::<JThrowable>(exception)
}

/// Throws a new exception of a Java class with a message.
fn throw_new(
    env: &mut Env<'_>,
    class: &jni::strings::JNIStr,
    message: &str,
) -> jni::errors::Result<()> {
    raised(env.throw_new(class, JNIString::new(message)))
}

/// Treats the error that a throw reports for the exception it raised as
/// success: the exception is meant to propagate to Java.
fn raised(result: jni::errors::Result<()>) -> jni::errors::Result<()> {
    match result {
        Ok(()) | Err(jni::errors::Error::JavaException) => Ok(()),
        Err(error) => Err(error),
    }
}

/// Creates a Java string, or null for absent text.
fn optional_string<'local>(
    env: &mut Env<'local>,
    text: Option<&str>,
) -> jni::errors::Result<JObject<'local>> {
    Ok(match text {
        Some(text) => env.new_string(text)?.into(),
        None => JObject::null(),
    })
}

/// Reads C API output text; absent text is `None`.
pub(crate) fn text(text: ScalardbAnalyticsConnectorString) -> Option<String> {
    if text.data.is_null() {
        return None;
    }
    // SAFETY: output text points to `length` bytes and lives as long as what
    // it belongs to, which the caller holds: an error, a metadata result
    // tree, a pushdown result, or the static information, which lives for
    // the process.
    let bytes = unsafe { slice::from_raw_parts(text.data.cast::<u8>(), text.length) };
    Some(String::from_utf8_lossy(bytes).into_owned())
}
