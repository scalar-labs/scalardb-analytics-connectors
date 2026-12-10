//! A connector library that breaks the header's rules for metadata results,
//! for the Java binding's tests (`MisbehavingLibraryTest`).
//!
//! The real library only returns well-formed results, so the JNI library's
//! checks of a result it cannot convert are reached only through a library
//! like this one. It exports `scalardb_analytics_connector_api` with the
//! version of the JNI library, opens Data Sources and sessions that hold
//! nothing, and answers each metadata request with the malformed result that
//! the request's first name selects (see [`namespace_list`] and
//! [`table_metadata`]). The functions the tests do not reach abort.
//!
//! It holds at most one result at a time: a request made while the previous
//! result is not freed fails with an error saying so, and a free of anything
//! but that result or null aborts the process. A result's memory is never reclaimed,
//! which a test process does not need.

use std::{
    ffi::{CString, c_char},
    process, ptr, slice,
    sync::{LazyLock, Mutex},
};

#[allow(
    dead_code,
    reason = "the declarations are shared with the JNI library, which uses others"
)]
#[path = "../src/ffi.rs"]
mod ffi;

use ffi::*;

/// A returned handle: the C API's handles are opaque, so any non-null
/// pointer serves.
const HANDLE: *mut u8 = ptr::dangling_mut();

/// The address of the result not yet freed, if any.
static LIVE: Mutex<Option<usize>> = Mutex::new(None);

static STATIC_INFORMATION: LazyLock<String> = LazyLock::new(|| {
    format!(
        r#"{{"library_version":"{}","connectors":[]}}"#,
        env!("CARGO_PKG_VERSION")
    )
});

/// Text that lives for the process, with the NUL terminator output text has.
fn text(value: &str) -> ScalardbAnalyticsConnectorString {
    let value = CString::new(value).unwrap().into_bytes_with_nul().leak();
    ScalardbAnalyticsConnectorString {
        data: value.as_ptr().cast(),
        length: value.len() - 1,
    }
}

const ABSENT: ScalardbAnalyticsConnectorString = ScalardbAnalyticsConnectorString {
    data: ptr::null(),
    length: 0,
};

/// Items that live for the process.
fn items<T>(items: Vec<T>) -> (*const T, usize) {
    let items = items.leak();
    (items.as_ptr(), items.len())
}

fn names(values: &[&str]) -> ScalardbAnalyticsConnectorNames {
    let (names, name_count) = items(values.iter().map(|value| text(value)).collect());
    ScalardbAnalyticsConnectorNames { names, name_count }
}

const NO_NAMES: ScalardbAnalyticsConnectorNames = ScalardbAnalyticsConnectorNames {
    names: ptr::null(),
    name_count: 0,
};

fn error(
    kind: ScalardbAnalyticsConnectorErrorKind,
    message: &str,
) -> *mut ScalardbAnalyticsConnectorError {
    Box::into_raw(Box::new(ScalardbAnalyticsConnectorError {
        kind,
        retryable: false,
        message: text(message),
        data_source_code: ABSENT,
        data_source_message: ABSENT,
        diagnostics: ptr::null(),
        diagnostic_count: 0,
    }))
}

/// Starts a request: fails if the previous result was not freed.
fn start() -> Result<(), *mut ScalardbAnalyticsConnectorError> {
    match *LIVE.lock().unwrap() {
        None => Ok(()),
        Some(_) => Err(error(
            ScalardbAnalyticsConnectorErrorKind::InvalidState,
            "the previous result was not freed",
        )),
    }
}

/// Hands a result to the caller, who frees it once.
fn hand_over<T>(result: T) -> *mut T {
    let result = Box::into_raw(Box::new(result));
    *LIVE.lock().unwrap() = Some(result as usize);
    result
}

/// Frees the result handed over, or null, which the header lets a free
/// function take; anything else aborts.
fn free<T>(result: *mut T) {
    if result.is_null() {
        return;
    }
    let mut live = LIVE.lock().unwrap();
    if *live != Some(result as usize) {
        process::abort();
    }
    *live = None;
}

/// The first name of a filter, or of the first requested table.
///
/// # Safety
///
/// `names` points to `count` NUL-terminated names.
unsafe fn first(names: *const *const c_char, count: usize) -> String {
    if count == 0 {
        return String::new();
    }
    // SAFETY: the caller's guarantee.
    unsafe { std::ffi::CStr::from_ptr(*names) }
        .to_string_lossy()
        .into_owned()
}

/// A list entry that is an item named `name`.
fn namespace_item(name: &str) -> ScalardbAnalyticsConnectorNamespaceEntry {
    ScalardbAnalyticsConnectorNamespaceEntry {
        state: ScalardbAnalyticsConnectorListedState::ITEM,
        namespace: names(&[name]),
        scope: NO_NAMES,
        reason: ABSENT,
    }
}

/// `namespace_list`: the first name of the filter selects the result.
///
/// | Name | Result |
/// | --- | --- |
/// | `unknown-state` | An entry whose state is 9 |
/// | `no-entries` | One entry, at a null pointer |
/// | `no-reason` | An unreadable entry without its reason |
/// | `late-unknown-state` | Two good entries, then one whose state is 9 |
/// | `error-and-result` | An error, together with a result |
/// | `no-result` | Success, but no result |
/// | anything else | One good entry |
unsafe extern "C" fn namespace_list(
    _session: *const ScalardbAnalyticsConnectorSession,
    namespaces: *const ScalardbAnalyticsConnectorNameFilter,
    _timeout_milliseconds: u64,
    _cancellation: *const ScalardbAnalyticsConnectorCancellation,
    out_list: *mut *mut ScalardbAnalyticsConnectorNamespaceList,
) -> *mut ScalardbAnalyticsConnectorError {
    if let Err(error) = start() {
        return error;
    }
    // SAFETY: the caller passes a filter, or null.
    let case = match unsafe { namespaces.as_ref() } {
        // SAFETY: as above.
        Some(filter) => unsafe { first(filter.names, filter.name_count) },
        None => String::new(),
    };
    let entries = match case.as_str() {
        "unknown-state" => vec![ScalardbAnalyticsConnectorNamespaceEntry {
            state: ScalardbAnalyticsConnectorListedState(9),
            ..namespace_item("bad")
        }],
        "no-entries" => {
            let list = ScalardbAnalyticsConnectorNamespaceList {
                entries: ptr::null(),
                entry_count: 1,
            };
            // SAFETY: the caller passes a writable output.
            unsafe { *out_list = hand_over(list) };
            return ptr::null_mut();
        }
        "no-reason" => vec![ScalardbAnalyticsConnectorNamespaceEntry {
            state: ScalardbAnalyticsConnectorListedState::UNREADABLE,
            namespace: NO_NAMES,
            scope: names(&["restricted"]),
            reason: ABSENT,
        }],
        "late-unknown-state" => vec![
            namespace_item("first"),
            namespace_item("second"),
            ScalardbAnalyticsConnectorNamespaceEntry {
                state: ScalardbAnalyticsConnectorListedState(9),
                ..namespace_item("bad")
            },
        ],
        "no-result" => return ptr::null_mut(),
        _ => vec![namespace_item("good")],
    };
    let (entries, entry_count) = items(entries);
    // SAFETY: the caller passes a writable output.
    unsafe {
        *out_list = hand_over(ScalardbAnalyticsConnectorNamespaceList {
            entries,
            entry_count,
        })
    };
    if case == "error-and-result" {
        return error(
            ScalardbAnalyticsConnectorErrorKind::DataSource,
            "the misbehaving source failed",
        );
    }
    ptr::null_mut()
}

unsafe extern "C" fn namespace_list_free(list: *mut ScalardbAnalyticsConnectorNamespaceList) {
    free(list);
}

/// `table_list`: one entry whose table kind is 99, which Java rejects.
unsafe extern "C" fn table_list(
    _session: *const ScalardbAnalyticsConnectorSession,
    _namespaces: *const ScalardbAnalyticsConnectorNameFilter,
    _tables: *const ScalardbAnalyticsConnectorNameFilter,
    _timeout_milliseconds: u64,
    _cancellation: *const ScalardbAnalyticsConnectorCancellation,
    out_list: *mut *mut ScalardbAnalyticsConnectorTableList,
) -> *mut ScalardbAnalyticsConnectorError {
    if let Err(error) = start() {
        return error;
    }
    let (entries, entry_count) = items(vec![ScalardbAnalyticsConnectorTableEntry {
        state: ScalardbAnalyticsConnectorListedState::ITEM,
        table: names(&["public", "orders"]),
        kind: ScalardbAnalyticsConnectorTableKind(99),
        other_kind: ABSENT,
        scope: NO_NAMES,
        reason: ABSENT,
    }]);
    // SAFETY: the caller passes a writable output.
    unsafe {
        *out_list = hand_over(ScalardbAnalyticsConnectorTableList {
            entries,
            entry_count,
        })
    };
    ptr::null_mut()
}

unsafe extern "C" fn table_list_free(list: *mut ScalardbAnalyticsConnectorTableList) {
    free(list);
}

/// An Analytics type without parameters.
fn simple_type(kind: u32) -> ScalardbAnalyticsConnectorAnalyticsType {
    ScalardbAnalyticsConnectorAnalyticsType {
        kind: ScalardbAnalyticsConnectorAnalyticsTypeKind(kind),
        decimal_precision: 0,
        decimal_scale: 0,
        element_type: ptr::null(),
        element_nullable: ScalardbAnalyticsConnectorBool(0),
        key_type: ptr::null(),
        value_type: ptr::null(),
        value_nullable: ScalardbAnalyticsConnectorBool(0),
        fields: ptr::null(),
        field_count: 0,
        members: ptr::null(),
        member_count: 0,
    }
}

/// `INT`, nested in `levels - 1` arrays, so that the outermost type is at
/// depth 1 and `INT` at depth `levels`.
fn nested_type(levels: usize) -> ScalardbAnalyticsConnectorAnalyticsType {
    let mut analytics_type = simple_type(4);
    for _ in 1..levels {
        analytics_type = ScalardbAnalyticsConnectorAnalyticsType {
            kind: ScalardbAnalyticsConnectorAnalyticsTypeKind::ARRAY,
            element_type: Box::leak(Box::new(analytics_type)),
            element_nullable: ScalardbAnalyticsConnectorBool(1),
            ..simple_type(0)
        };
    }
    analytics_type
}

/// A mapped column of an Analytics type.
fn column(
    analytics_type: ScalardbAnalyticsConnectorAnalyticsType,
) -> ScalardbAnalyticsConnectorColumn {
    ScalardbAnalyticsConnectorColumn {
        name: text("value"),
        ordinal: 1,
        nullable: ScalardbAnalyticsConnectorBool(1),
        source_id: ScalardbAnalyticsConnectorReportedText {
            state: ScalardbAnalyticsConnectorReportedState::NOT_OFFERED,
            value: ABSENT,
            missing_reason: ABSENT,
        },
        type_state: ScalardbAnalyticsConnectorColumnTypeState::MAPPED,
        data_source_type: text("source type"),
        analytics_type,
        unsupported_reason: ScalardbAnalyticsConnectorUnsupportedReason(0),
        unread_reason: ABSENT,
    }
}

/// Table metadata with one column and no constraints.
fn metadata(column: ScalardbAnalyticsConnectorColumn) -> ScalardbAnalyticsConnectorTableMetadata {
    let (columns, column_count) = items(vec![column]);
    ScalardbAnalyticsConnectorTableMetadata {
        table: names(&["public", "orders"]),
        kind: ScalardbAnalyticsConnectorTableKind(1),
        other_kind: ABSENT,
        source_id: ScalardbAnalyticsConnectorReportedText {
            state: ScalardbAnalyticsConnectorReportedState::NOT_OFFERED,
            value: ABSENT,
            missing_reason: ABSENT,
        },
        columns,
        column_count,
        columns_may_be_hidden: ScalardbAnalyticsConnectorBool(0),
        constraints_state: ScalardbAnalyticsConnectorReportedState::VALUE,
        constraints_missing_reason: ABSENT,
        constraints: ptr::null(),
        constraint_count: 0,
    }
}

/// A complete table record with its metadata.
fn record(
    metadata: ScalardbAnalyticsConnectorTableMetadata,
) -> ScalardbAnalyticsConnectorTableRecord {
    ScalardbAnalyticsConnectorTableRecord {
        state: ScalardbAnalyticsConnectorTableRecordState::COMPLETE,
        table: names(&["public", "orders"]),
        table_metadata: Box::leak(Box::new(metadata)),
        source_metadata: Box::leak(Box::new(ScalardbAnalyticsConnectorSourceMetadata {
            connector: text("misbehaving"),
            document: ScalardbAnalyticsConnectorJson { text: text("{}") },
        })),
        read_at_microseconds: 0,
        reason: ABSENT,
    }
}

/// `table_metadata`: the first name of the first table selects the result.
///
/// | Name | Result |
/// | --- | --- |
/// | `unknown-record-state` | A record whose state is 99 |
/// | `no-metadata` | A complete record without its table metadata |
/// | `unknown-type-state` | A column whose type state is 7 |
/// | `bad-truth` | A column whose nullability is 2 |
/// | `unknown-constraint-kind` | A constraint whose kind is 9 |
/// | `no-element-type` | An `ARRAY` column without its element type |
/// | `cyclic-type` | An `ARRAY` column that is its own element type |
/// | `depth-64` | A column type nested 64 levels deep |
/// | `depth-65` | A column type nested 65 levels deep |
/// | `unknown-type-kind` | A column whose Analytics type kind is 99 |
/// | anything else | One good record |
unsafe extern "C" fn table_metadata(
    _session: *const ScalardbAnalyticsConnectorSession,
    tables: *const ScalardbAnalyticsConnectorNames,
    table_count: usize,
    _timeout_milliseconds: u64,
    _cancellation: *const ScalardbAnalyticsConnectorCancellation,
    out_result: *mut *mut ScalardbAnalyticsConnectorTableMetadataResult,
) -> *mut ScalardbAnalyticsConnectorError {
    if let Err(error) = start() {
        return error;
    }
    let case = if table_count == 0 {
        String::new()
    } else {
        // SAFETY: the caller passes `table_count` tables of names with
        // lengths.
        let table = unsafe { &*tables };
        if table.name_count == 0 {
            String::new()
        } else {
            // SAFETY: as above.
            let name = unsafe { &*table.names };
            // SAFETY: as above.
            let bytes = unsafe { slice::from_raw_parts(name.data.cast::<u8>(), name.length) };
            String::from_utf8_lossy(bytes).into_owned()
        }
    };
    let good = || record(metadata(column(simple_type(4))));
    let record = match case.as_str() {
        "unknown-record-state" => ScalardbAnalyticsConnectorTableRecord {
            state: ScalardbAnalyticsConnectorTableRecordState(99),
            ..good()
        },
        "no-metadata" => ScalardbAnalyticsConnectorTableRecord {
            table_metadata: ptr::null(),
            ..good()
        },
        "unknown-type-state" => record(metadata(ScalardbAnalyticsConnectorColumn {
            type_state: ScalardbAnalyticsConnectorColumnTypeState(7),
            ..column(simple_type(4))
        })),
        "bad-truth" => record(metadata(ScalardbAnalyticsConnectorColumn {
            nullable: ScalardbAnalyticsConnectorBool(2),
            ..column(simple_type(4))
        })),
        "unknown-constraint-kind" => {
            let (constraints, constraint_count) =
                items(vec![ScalardbAnalyticsConnectorConstraint {
                    name: text("orders_check"),
                    enforced: ScalardbAnalyticsConnectorBool(1),
                    kind: ScalardbAnalyticsConnectorConstraintKind(9),
                    columns: NO_NAMES,
                    unique_kind: ScalardbAnalyticsConnectorUniqueKind(0),
                    condition: ABSENT,
                    referenced_table: NO_NAMES,
                    referenced_columns: NO_NAMES,
                    expression: ABSENT,
                }]);
            record(ScalardbAnalyticsConnectorTableMetadata {
                constraints,
                constraint_count,
                ..metadata(column(simple_type(4)))
            })
        }
        "no-element-type" => record(metadata(column(ScalardbAnalyticsConnectorAnalyticsType {
            kind: ScalardbAnalyticsConnectorAnalyticsTypeKind::ARRAY,
            ..simple_type(0)
        }))),
        "cyclic-type" => {
            let cyclic = Box::leak(Box::new(ScalardbAnalyticsConnectorAnalyticsType {
                kind: ScalardbAnalyticsConnectorAnalyticsTypeKind::ARRAY,
                ..simple_type(0)
            }));
            cyclic.element_type = &raw const *cyclic;
            record(metadata(column(ScalardbAnalyticsConnectorAnalyticsType {
                kind: ScalardbAnalyticsConnectorAnalyticsTypeKind::ARRAY,
                element_type: cyclic,
                ..simple_type(0)
            })))
        }
        "depth-64" => record(metadata(column(nested_type(64)))),
        "depth-65" => record(metadata(column(nested_type(65)))),
        "unknown-type-kind" => record(metadata(column(simple_type(99)))),
        _ => good(),
    };
    let (records, record_count) = items(vec![record]);
    let component = |name: &str| ScalardbAnalyticsConnectorComponent {
        name: text(name),
        version: text("1.0.0"),
    };
    // SAFETY: the caller passes a writable output.
    unsafe {
        *out_result = hand_over(ScalardbAnalyticsConnectorTableMetadataResult {
            records,
            record_count,
            retrieval: ScalardbAnalyticsConnectorRetrieval {
                connector: component("misbehaving"),
                adbc_driver: ScalardbAnalyticsConnectorComponent {
                    name: ABSENT,
                    version: ABSENT,
                },
                library_version: text(env!("CARGO_PKG_VERSION")),
            },
        })
    };
    ptr::null_mut()
}

unsafe extern "C" fn table_metadata_result_free(
    result: *mut ScalardbAnalyticsConnectorTableMetadataResult,
) {
    free(result);
}

extern "C" fn static_information() -> ScalardbAnalyticsConnectorString {
    ScalardbAnalyticsConnectorString {
        data: STATIC_INFORMATION.as_ptr().cast(),
        length: STATIC_INFORMATION.len(),
    }
}

unsafe extern "C" fn library_initialize(
    _settings: *const ScalardbAnalyticsConnectorLibrarySettings,
) -> *mut ScalardbAnalyticsConnectorError {
    ptr::null_mut()
}

extern "C" fn library_shutdown() -> *mut ScalardbAnalyticsConnectorError {
    ptr::null_mut()
}

extern "C" fn library_is_initialized() -> bool {
    true
}

unsafe extern "C" fn data_source_open(
    _connector: *const c_char,
    _options: *const ScalardbAnalyticsConnectorOption,
    _option_count: usize,
    _connection_timeout_milliseconds: u64,
    out_data_source: *mut *mut ScalardbAnalyticsConnectorDataSource,
) -> *mut ScalardbAnalyticsConnectorError {
    // SAFETY: the caller passes a writable output.
    unsafe { *out_data_source = HANDLE.cast() };
    ptr::null_mut()
}

unsafe extern "C" fn data_source_close(_data_source: *mut ScalardbAnalyticsConnectorDataSource) {}

unsafe extern "C" fn session_open(
    _data_source: *const ScalardbAnalyticsConnectorDataSource,
    out_session: *mut *mut ScalardbAnalyticsConnectorSession,
) -> *mut ScalardbAnalyticsConnectorError {
    // SAFETY: the caller passes a writable output.
    unsafe { *out_session = HANDLE.cast() };
    ptr::null_mut()
}

unsafe extern "C" fn session_close(_session: *mut ScalardbAnalyticsConnectorSession) {}

unsafe extern "C" fn error_free(error: *mut ScalardbAnalyticsConnectorError) {
    // SAFETY: every error is a box this library made.
    drop(unsafe { Box::from_raw(error) });
}

/// A function the tests do not reach, of the given signature, which aborts.
macro_rules! unreached {
    (fn($($argument:ty),* $(,)?) $(-> $result:ty)?) => {{
        unsafe extern "C" fn unreached($(_: $argument),*) $(-> $result)? {
            process::abort()
        }
        unreached
    }};
}

static API: LazyLock<ScalardbAnalyticsConnectorApi> =
    LazyLock::new(|| ScalardbAnalyticsConnectorApi {
        static_information,
        library_initialize,
        library_shutdown,
        data_source_open,
        data_source_close,
        session_open,
        session_close,
        plan_pushdown: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorSession,
                ScalardbAnalyticsConnectorBytes,
                *mut *mut ScalardbAnalyticsConnectorPushdownResult,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        pushdown_result_is_planned: unreached!(
            fn(*const ScalardbAnalyticsConnectorPushdownResult) -> bool
        ),
        pushdown_result_unsupported_reason: unreached!(
            fn(*const ScalardbAnalyticsConnectorPushdownResult) -> ScalardbAnalyticsConnectorString
        ),
        pushdown_result_remote_plan: unreached!(
            fn(*const ScalardbAnalyticsConnectorPushdownResult) -> ScalardbAnalyticsConnectorBytes
        ),
        pushdown_result_local_plan: unreached!(
            fn(*const ScalardbAnalyticsConnectorPushdownResult) -> ScalardbAnalyticsConnectorBytes
        ),
        pushdown_result_remote_execution: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorPushdownResult,
                *mut *mut ScalardbAnalyticsConnectorRemoteExecution,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        pushdown_result_free: unreached!(fn(*mut ScalardbAnalyticsConnectorPushdownResult)),
        remote_execution_encode: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorRemoteExecution,
                *mut ScalardbAnalyticsConnectorOwnedBytes,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        remote_execution_restore: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorSession,
                ScalardbAnalyticsConnectorBytes,
                *mut *mut ScalardbAnalyticsConnectorRemoteExecution,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        remote_execution_free: unreached!(fn(*mut ScalardbAnalyticsConnectorRemoteExecution)),
        read_start: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorSession,
                *const ScalardbAnalyticsConnectorRemoteExecution,
                u64,
                *mut *mut ScalardbAnalyticsConnectorOperation,
                *mut ArrowArrayStream,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        cancellation_create: unreached!(
            fn(
                *mut *mut ScalardbAnalyticsConnectorCancellation,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        cancellation_cancel: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorCancellation,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        cancellation_free: unreached!(fn(*mut ScalardbAnalyticsConnectorCancellation)),
        namespace_list,
        namespace_list_free,
        table_list,
        table_list_free,
        table_metadata,
        table_metadata_result_free,
        table_metadata_compare: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorTableMetadata,
                *const ScalardbAnalyticsConnectorTableMetadata,
                *mut *mut ScalardbAnalyticsConnectorTableMetadataDifferences,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        table_metadata_differences_free: unreached!(
            fn(*mut ScalardbAnalyticsConnectorTableMetadataDifferences)
        ),
        source_metadata_compare: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorSourceMetadata,
                *const ScalardbAnalyticsConnectorSourceMetadata,
                *mut *mut ScalardbAnalyticsConnectorSourceMetadataDifferences,
            ) -> *mut ScalardbAnalyticsConnectorError
        ),
        source_metadata_differences_free: unreached!(
            fn(*mut ScalardbAnalyticsConnectorSourceMetadataDifferences)
        ),
        operation_cancel: unreached!(
            fn(*const ScalardbAnalyticsConnectorOperation) -> *mut ScalardbAnalyticsConnectorError
        ),
        operation_error: unreached!(
            fn(
                *const ScalardbAnalyticsConnectorOperation,
            ) -> *const ScalardbAnalyticsConnectorError
        ),
        operation_close: unreached!(fn(*mut ScalardbAnalyticsConnectorOperation)),
        error_free,
        owned_bytes_free: unreached!(fn(ScalardbAnalyticsConnectorOwnedBytes)),
        library_is_initialized,
    });

/// The one function a connector library exports.
#[unsafe(no_mangle)]
pub extern "C" fn scalardb_analytics_connector_api() -> *const ScalardbAnalyticsConnectorApi {
    &raw const *API
}
