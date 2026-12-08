//! Opening `libconnector_api` and reaching its C API.
//!
//! The Java binding names the library file by its absolute real path, which
//! is opened once per process with `dlopen(path, RTLD_NOW | RTLD_LOCAL)`:
//!
//! - The dynamic linker identifies a library file by its device and inode, so
//!   when the process already loaded the same file, such as through the
//!   DuckDB extension, which links it, `dlopen` returns that library and
//!   both callers share its one process-wide state, including its
//!   initialization. Another file, even a copy, is a second instance.
//! - `RTLD_LOCAL` keeps the library's symbols out of the process's global
//!   namespace: the one function this library needs is looked up in the
//!   handle, and nothing else in the process should bind to it by name. A
//!   library already loaded with `RTLD_GLOBAL` stays global.
//! - `RTLD_NOW` resolves every symbol of the library when it is opened, so a
//!   missing dependency fails the load instead of a later call.
//!
//! The library is never closed: the C API's state lives for the process.
//!
//! The function table matches the header of the same library version, which
//! the table does not carry, so the static information's `library_version`
//! must be this library's version.

use std::{path::Path, slice, sync::OnceLock};

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW, Symbol};

use crate::ffi::{API_FUNCTION, ApiFunction, ScalardbAnalyticsConnectorApi};

/// The opened library, which is never closed, and its function table.
struct Opened {
    _library: Library,
    api: &'static ScalardbAnalyticsConnectorApi,
}

// SAFETY: the function table is immutable and its functions may be called
// from any thread; the library handle is only kept open.
unsafe impl Send for Opened {}
unsafe impl Sync for Opened {}

static OPENED: OnceLock<Opened> = OnceLock::new();

/// Why the library could not be opened.
#[derive(Debug)]
pub(crate) enum OpenError {
    /// The library is already open; the Java binding opens it once.
    AlreadyOpen,
    /// The file is not a loadable library, or does not export the C API.
    Unusable(String),
}

/// Opens the library at `path`, an absolute path, and checks its version.
pub(crate) fn open(path: &Path) -> Result<(), OpenError> {
    if OPENED.get().is_some() {
        return Err(OpenError::AlreadyOpen);
    }
    let unusable = |reason: String| OpenError::Unusable(format!("{}: {reason}", path.display()));
    // SAFETY: the library is libconnector_api, whose initializers have no
    // preconditions; a file that is not is rejected below before any of its
    // functions is called.
    let library = unsafe { Library::open(Some(path), RTLD_NOW | RTLD_LOCAL) }
        .map_err(|error| unusable(error.to_string()))?;
    // SAFETY: the symbol is declared in the header with this type.
    let api: Symbol<ApiFunction> = unsafe { library.get(API_FUNCTION) }
        .map_err(|_| unusable("it does not export scalardb_analytics_connector_api".into()))?;
    // SAFETY: the function takes no arguments and returns a table that lives
    // as long as the library, which is never closed.
    let api = unsafe { api().as_ref() }
        .ok_or_else(|| unusable("scalardb_analytics_connector_api returned null".into()))?;
    let version = library_version(api).map_err(unusable)?;
    if version != env!("CARGO_PKG_VERSION") {
        return Err(unusable(format!(
            "it is version {version}, and this Java binding needs version {}",
            env!("CARGO_PKG_VERSION")
        )));
    }
    OPENED
        .set(Opened {
            _library: library,
            api,
        })
        .map_err(|_| OpenError::AlreadyOpen)
}

/// Returns the C API of the opened library, if it is open.
pub(crate) fn api() -> Option<&'static ScalardbAnalyticsConnectorApi> {
    OPENED.get().map(|opened| opened.api)
}

/// Reads `library_version` from the static information document.
fn library_version(api: &ScalardbAnalyticsConnectorApi) -> Result<String, String> {
    let document = (api.static_information)();
    if document.data.is_null() {
        return Err("it returned no static information".into());
    }
    // SAFETY: the document is `length` bytes that live for the process.
    let document = unsafe { slice::from_raw_parts(document.data.cast::<u8>(), document.length) };
    serde_json::from_slice::<serde_json::Value>(document)
        .ok()
        .and_then(|document| document["library_version"].as_str().map(str::to_owned))
        .ok_or_else(|| "its static information has no library_version".into())
}
