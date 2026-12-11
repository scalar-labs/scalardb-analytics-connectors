//! Opening `libconnector_api`, its static information, and its
//! initialization and shutdown.

use std::{ffi::CString, path::Path, ptr};

use jni::{
    Env, EnvUnowned,
    objects::{JClass, JObject, JString},
};

use crate::{
    failure::{self, Failure, ReturnedError, ThrowConnectorException, api},
    ffi::ScalardbAnalyticsConnectorLibrarySettings,
    handle, loader,
};

/// `NativeMethods.openConnectorApi(String libraryFile)`: opens the
/// `libconnector_api` file at an absolute path for the other entry points to
/// call, as [`loader`] describes.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_openConnectorApi<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    library_file: JString<'local>,
) {
    env.with_env(|env| -> Result<(), Failure> {
        let library_file = library_file.try_to_string(env)?;
        Ok(loader::open(Path::new(&library_file))?)
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.staticInformation()`: calls `static_information` and
/// returns the JSON document as a `String`. It is available before
/// initialization.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_staticInformation<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
) -> JObject<'local> {
    env.with_env(|env| -> Result<JObject<'local>, Failure> {
        let document = failure::text((api()?.static_information)()).unwrap_or_default();
        Ok(env.new_string(document)?.into())
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.libraryInitialize(String adbcDriverDirectory, String odbcDriverDirectory)`:
/// calls `library_initialize`; a null directory is not configured.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_libraryInitialize<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    adbc_driver_directory: JString<'local>,
    odbc_driver_directory: JString<'local>,
) {
    env.with_env(|env| -> Result<(), Failure> {
        let adbc_driver_directory =
            optional_text(env, &adbc_driver_directory, "the ADBC driver directory")?;
        let odbc_driver_directory =
            optional_text(env, &odbc_driver_directory, "the ODBC driver directory")?;
        let settings = ScalardbAnalyticsConnectorLibrarySettings {
            adbc_driver_directory: adbc_driver_directory
                .as_ref()
                .map_or(ptr::null(), |text| text.as_ptr()),
            odbc_driver_directory: odbc_driver_directory
                .as_ref()
                .map_or(ptr::null(), |text| text.as_ptr()),
        };
        let api = api()?;
        // SAFETY: the settings and the text they point to outlive the call.
        ReturnedError::check(api, unsafe { (api.library_initialize)(&settings) })
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.libraryIsInitialized()`: calls `library_is_initialized`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_libraryIsInitialized<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
) -> bool {
    env.with_env(|_| -> Result<bool, Failure> { Ok((api()?.library_is_initialized)()) })
        .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.libraryShutdown()`: calls `library_shutdown`.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_libraryShutdown<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
) {
    env.with_env(|_| -> Result<(), Failure> {
        let api = api()?;
        ReturnedError::check(api, (api.library_shutdown)())
    })
    .resolve::<ThrowConnectorException>()
}

/// Converts an optional Java string argument to C input text.
fn optional_text(
    env: &Env<'_>,
    text: &JString<'_>,
    name: &str,
) -> Result<Option<CString>, Failure> {
    if text.is_null() {
        return Ok(None);
    }
    handle::text(env, text, name).map(Some)
}
