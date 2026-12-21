//! A connector library that breaks the header's rules for metadata results,
//! pushdown results, and reads, for the Java binding's tests
//! (`MisbehavingLibraryTest`).
//!
//! The real library only returns well-formed results, so the JNI library's
//! checks of a result it cannot convert are reached only through a library
//! like this one. It exports `scalardb_analytics_connector_api` with the
//! version of the JNI library, opens Data Sources and sessions that hold
//! nothing, and answers each metadata request with the malformed result that
//! the request's first name selects (see [`namespace_list`] and
//! [`table_metadata`]), each pushdown request with the result its offered
//! plan's text selects ([`plan_pushdown`]), and each read with what the name
//! a remote execution was restored from selects ([`read_start`]). The
//! functions the tests do not reach abort.
//!
//! It holds at most one result at a time, counting a read's stream and
//! encoded bytes as results: a request made while the previous result is not
//! freed fails with an error saying so, and a free of anything but that
//! result or null aborts the process. Remote executions and operations are
//! tracked too: closing one that is not open aborts, and the namespace list
//! `handles` returns how many are open. Memory is never reclaimed, which a
//! test process does not need.

use std::{
    collections::BTreeMap,
    ffi::{CString, c_char, c_int},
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

/// The open remote executions and operations, by address, with the name that
/// selects what the functions given them do.
static HANDLES: Mutex<BTreeMap<usize, String>> = Mutex::new(BTreeMap::new());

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

/// Opens a remote execution or an operation named `name`.
fn open_handle<T>(name: &str) -> *mut T {
    let handle = Box::into_raw(Box::new(0u8));
    HANDLES
        .lock()
        .unwrap()
        .insert(handle as usize, name.to_owned());
    handle.cast()
}

/// Returns the name of an open handle; any other pointer aborts.
fn handle_name<T>(handle: *const T) -> String {
    match HANDLES.lock().unwrap().get(&(handle as usize)) {
        Some(name) => name.clone(),
        None => process::abort(),
    }
}

/// Closes an open handle, or null; any other pointer aborts.
fn close_handle<T>(handle: *mut T) {
    if !handle.is_null() && HANDLES.lock().unwrap().remove(&(handle as usize)).is_none() {
        process::abort();
    }
}

/// Reads input bytes as text.
///
/// # Safety
///
/// `bytes` holds `length` readable bytes.
unsafe fn bytes_text(bytes: ScalardbAnalyticsConnectorBytes) -> String {
    // SAFETY: the caller's guarantee.
    String::from_utf8_lossy(unsafe { slice::from_raw_parts(bytes.data, bytes.length) }).into_owned()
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
/// | `handles` | One entry named by the number of open handles |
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
        "handles" => vec![namespace_item(&HANDLES.lock().unwrap().len().to_string())],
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

/// A pushdown result: the text of the offered plan, which selects it.
struct PushdownCase(String);

/// `plan_pushdown`: the offered plan's text selects the result.
///
/// | Text | Result |
/// | --- | --- |
/// | `planned` | Planned: remote plan `remote`, no local plan |
/// | `planned-local` | Planned: remote plan `remote`, local plan `local` |
/// | `no-remote-plan` | Planned, without a remote plan |
/// | `bad-bytes` | Planned, with a remote plan of 3 bytes at a null pointer |
/// | `no-remote-execution` | Planned, and its remote execution is null without an error |
/// | `remote-execution-error` | Planned, and taking its remote execution fails |
/// | `unsupported` | Unsupported, with a reason |
/// | `unsupported-no-reason` | Unsupported, without a reason |
/// | `error-and-result` | An error, together with a result |
/// | `error-kind-99` | An error of kind 99 |
/// | `no-result` | Success, but no result |
unsafe extern "C" fn plan_pushdown(
    _session: *const ScalardbAnalyticsConnectorSession,
    offered_plan: ScalardbAnalyticsConnectorBytes,
    out_result: *mut *mut ScalardbAnalyticsConnectorPushdownResult,
) -> *mut ScalardbAnalyticsConnectorError {
    if let Err(error) = start() {
        return error;
    }
    // SAFETY: the caller passes readable bytes.
    let case = unsafe { bytes_text(offered_plan) };
    match case.as_str() {
        "no-result" => return ptr::null_mut(),
        "error-kind-99" => {
            let error = error(ScalardbAnalyticsConnectorErrorKind::Internal, "kind 99");
            // SAFETY: the error was just made; its kind is written as the
            // `int` it is stored as, with a value the enumeration lacks.
            unsafe { (&raw mut (*error).kind).cast::<i32>().write(99) };
            return error;
        }
        _ => {}
    }
    // SAFETY: the caller passes a writable output.
    unsafe { *out_result = hand_over(PushdownCase(case.clone())).cast() };
    if case == "error-and-result" {
        return error(
            ScalardbAnalyticsConnectorErrorKind::DataSource,
            "the misbehaving source failed",
        );
    }
    ptr::null_mut()
}

/// Returns the case of a live pushdown result.
///
/// # Safety
///
/// `result` was returned by [`plan_pushdown`] and is not freed.
unsafe fn pushdown_case<'a>(result: *const ScalardbAnalyticsConnectorPushdownResult) -> &'a str {
    // SAFETY: the caller's guarantee.
    unsafe { &(*result.cast::<PushdownCase>()).0 }
}

unsafe extern "C" fn pushdown_result_is_planned(
    result: *const ScalardbAnalyticsConnectorPushdownResult,
) -> bool {
    // SAFETY: the caller passes a live result.
    !unsafe { pushdown_case(result) }.starts_with("unsupported")
}

unsafe extern "C" fn pushdown_result_unsupported_reason(
    result: *const ScalardbAnalyticsConnectorPushdownResult,
) -> ScalardbAnalyticsConnectorString {
    // SAFETY: the caller passes a live result.
    match unsafe { pushdown_case(result) } {
        "unsupported" => text("the misbehaving connector cannot plan this"),
        _ => ABSENT,
    }
}

/// Bytes that live for the process.
fn static_bytes(value: &'static str) -> ScalardbAnalyticsConnectorBytes {
    ScalardbAnalyticsConnectorBytes {
        data: value.as_ptr(),
        length: value.len(),
    }
}

const NO_BYTES: ScalardbAnalyticsConnectorBytes = ScalardbAnalyticsConnectorBytes {
    data: ptr::null(),
    length: 0,
};

unsafe extern "C" fn pushdown_result_remote_plan(
    result: *const ScalardbAnalyticsConnectorPushdownResult,
) -> ScalardbAnalyticsConnectorBytes {
    // SAFETY: the caller passes a live result.
    match unsafe { pushdown_case(result) } {
        "no-remote-plan" => NO_BYTES,
        "bad-bytes" => ScalardbAnalyticsConnectorBytes {
            data: ptr::null(),
            length: 3,
        },
        _ => static_bytes("remote"),
    }
}

unsafe extern "C" fn pushdown_result_local_plan(
    result: *const ScalardbAnalyticsConnectorPushdownResult,
) -> ScalardbAnalyticsConnectorBytes {
    // SAFETY: the caller passes a live result.
    match unsafe { pushdown_case(result) } {
        "planned-local" => static_bytes("local"),
        _ => NO_BYTES,
    }
}

unsafe extern "C" fn pushdown_result_remote_execution(
    result: *const ScalardbAnalyticsConnectorPushdownResult,
    out_remote_execution: *mut *mut ScalardbAnalyticsConnectorRemoteExecution,
) -> *mut ScalardbAnalyticsConnectorError {
    // SAFETY: the caller passes a live result.
    match unsafe { pushdown_case(result) } {
        "no-remote-execution" => ptr::null_mut(),
        "remote-execution-error" => error(
            ScalardbAnalyticsConnectorErrorKind::Resource,
            "the misbehaving connector has no remote execution",
        ),
        _ => {
            // SAFETY: the caller passes a writable output.
            unsafe { *out_remote_execution = open_handle("planned") };
            ptr::null_mut()
        }
    }
}

unsafe extern "C" fn pushdown_result_free(result: *mut ScalardbAnalyticsConnectorPushdownResult) {
    free(result);
}

/// `remote_execution_restore`: a remote execution named by the bytes' text,
/// which selects what [`remote_execution_encode`] and [`read_start`] do.
unsafe extern "C" fn remote_execution_restore(
    _session: *const ScalardbAnalyticsConnectorSession,
    bytes: ScalardbAnalyticsConnectorBytes,
    out_remote_execution: *mut *mut ScalardbAnalyticsConnectorRemoteExecution,
) -> *mut ScalardbAnalyticsConnectorError {
    // SAFETY: the caller passes readable bytes and a writable output.
    unsafe { *out_remote_execution = open_handle(&bytes_text(bytes)) };
    ptr::null_mut()
}

unsafe extern "C" fn remote_execution_free(
    remote_execution: *mut ScalardbAnalyticsConnectorRemoteExecution,
) {
    close_handle(remote_execution);
}

/// `remote_execution_encode`: the remote execution's name as bytes, except
/// that `encode-null` succeeds without bytes and `encode-error` fails.
unsafe extern "C" fn remote_execution_encode(
    remote_execution: *const ScalardbAnalyticsConnectorRemoteExecution,
    out_bytes: *mut ScalardbAnalyticsConnectorOwnedBytes,
) -> *mut ScalardbAnalyticsConnectorError {
    if let Err(error) = start() {
        return error;
    }
    let name = handle_name(remote_execution);
    match name.as_str() {
        "encode-null" => ptr::null_mut(),
        "encode-error" => error(
            ScalardbAnalyticsConnectorErrorKind::Resource,
            "the misbehaving connector cannot encode",
        ),
        _ => {
            let bytes = name.into_bytes().leak();
            *LIVE.lock().unwrap() = Some(bytes.as_ptr() as usize);
            // SAFETY: the caller passes a writable output.
            unsafe {
                *out_bytes = ScalardbAnalyticsConnectorOwnedBytes {
                    data: bytes.as_mut_ptr(),
                    length: bytes.len(),
                }
            };
            ptr::null_mut()
        }
    }
}

unsafe extern "C" fn owned_bytes_free(bytes: ScalardbAnalyticsConnectorOwnedBytes) {
    free(bytes.data);
}

/// A stream callback the tests do not reach.
unsafe extern "C" fn unreached_stream_call(
    _stream: *mut ArrowArrayStream,
    _out: *mut ArrowSchema,
) -> c_int {
    process::abort()
}

/// A pull the tests do not reach.
unsafe extern "C" fn unreached_pull(
    _stream: *mut ArrowArrayStream,
    _out: *mut ArrowArray,
) -> c_int {
    process::abort()
}

unsafe extern "C" fn unreached_last_error(_stream: *mut ArrowArrayStream) -> *const c_char {
    process::abort()
}

/// Releases a stream: frees its result and marks it released.
unsafe extern "C" fn release_stream(stream: *mut ArrowArrayStream) {
    // SAFETY: the caller passes a live stream this library wrote.
    unsafe {
        free((*stream).private_data);
        (*stream).release = None;
    }
}

/// Writes a live stream, which counts as the result not yet freed.
///
/// # Safety
///
/// `out_stream` is writable.
unsafe fn write_stream(out_stream: *mut ArrowArrayStream) {
    let private_data = hand_over(0u8).cast();
    // SAFETY: the caller's guarantee.
    unsafe {
        out_stream.write(ArrowArrayStream {
            get_schema: Some(unreached_stream_call),
            get_next: Some(unreached_pull),
            get_last_error: Some(unreached_last_error),
            release: Some(release_stream),
            private_data,
        })
    };
}

/// `read_start`: the remote execution's name selects the read.
///
/// | Name | Read |
/// | --- | --- |
/// | `read-no-operation` | Success with a stream, but no operation |
/// | `read-no-stream` | Success with an operation, but no stream |
/// | `read-error-and-stream` | An error, together with a stream |
/// | `bad-error-kind` | An operation whose error has kind 99, and a stream |
/// | anything else | An operation without an error, and a stream |
unsafe extern "C" fn read_start(
    _session: *const ScalardbAnalyticsConnectorSession,
    remote_execution: *const ScalardbAnalyticsConnectorRemoteExecution,
    _timeout_milliseconds: u64,
    out_operation: *mut *mut ScalardbAnalyticsConnectorOperation,
    out_stream: *mut ArrowArrayStream,
) -> *mut ScalardbAnalyticsConnectorError {
    if let Err(error) = start() {
        return error;
    }
    let name = handle_name(remote_execution);
    // SAFETY (for each block): the caller passes writable outputs.
    match name.as_str() {
        "read-no-operation" => unsafe { write_stream(out_stream) },
        "read-no-stream" => unsafe { *out_operation = open_handle(&name) },
        "read-error-and-stream" => {
            unsafe { write_stream(out_stream) };
            return error(
                ScalardbAnalyticsConnectorErrorKind::DataSource,
                "the misbehaving read failed",
            );
        }
        _ => unsafe {
            *out_operation = open_handle(&name);
            write_stream(out_stream);
        },
    }
    ptr::null_mut()
}

unsafe extern "C" fn operation_cancel(
    operation: *const ScalardbAnalyticsConnectorOperation,
) -> *mut ScalardbAnalyticsConnectorError {
    handle_name(operation);
    ptr::null_mut()
}

/// The error of a `bad-error-kind` operation, which lives for the process.
static BAD_KIND_ERROR: LazyLock<usize> = LazyLock::new(|| {
    let error = error(ScalardbAnalyticsConnectorErrorKind::Internal, "kind 99");
    // SAFETY: the error was just made; its kind is written as the `int` it is
    // stored as, with a value the enumeration lacks.
    unsafe { (&raw mut (*error).kind).cast::<i32>().write(99) };
    error as usize
});

unsafe extern "C" fn operation_error(
    operation: *const ScalardbAnalyticsConnectorOperation,
) -> *const ScalardbAnalyticsConnectorError {
    match handle_name(operation).as_str() {
        "bad-error-kind" => *BAD_KIND_ERROR as *const _,
        _ => ptr::null(),
    }
}

unsafe extern "C" fn operation_close(operation: *mut ScalardbAnalyticsConnectorOperation) {
    close_handle(operation);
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
        plan_pushdown,
        pushdown_result_is_planned,
        pushdown_result_unsupported_reason,
        pushdown_result_remote_plan,
        pushdown_result_local_plan,
        pushdown_result_remote_execution,
        pushdown_result_free,
        remote_execution_encode,
        remote_execution_restore,
        remote_execution_free,
        read_start,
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
        operation_cancel,
        operation_error,
        operation_close,
        error_free,
        owned_bytes_free,
        library_is_initialized,
    });

/// The one function a connector library exports.
#[unsafe(no_mangle)]
pub extern "C" fn scalardb_analytics_connector_api() -> *const ScalardbAnalyticsConnectorApi {
    &raw const *API
}
