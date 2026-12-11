//! The C API declarations this library uses, mirrored from
//! `crates/connector-api/include/scalardb_analytics_connector.h`, which
//! documents them.
//!
//! The library does not depend on `connector-api`, which carries the
//! Connectors and the runtime, so it declares the C types itself. Each type
//! with fields here is declared as the header declares it; the `c_header`
//! test generates C from this module and checks it against the header. A
//! type whose fields no entry point reads yet is opaque here, and gets its
//! fields when one does.

use std::ffi::{c_char, c_int, c_void};

/// Text: input text with a length, or output text with a NUL terminator after
/// `length` bytes; absent text has a null `data`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorString {
    pub data: *const c_char,
    pub length: usize,
}

/// Borrowed bytes.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorBytes {
    pub data: *const u8,
    pub length: usize,
}

/// Bytes owned by the caller, freed with `owned_bytes_free`.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorOwnedBytes {
    pub data: *mut u8,
    pub length: usize,
}

/// Settings received once per process at initialization.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorLibrarySettings {
    pub adbc_driver_directory: *const c_char,
    pub odbc_driver_directory: *const c_char,
}

/// One connection option passed when opening a Data Source.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorOption {
    pub key: *const c_char,
    pub value: *const c_char,
}

/// A set of names matched exactly.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorNameFilter {
    pub names: *const *const c_char,
    pub name_count: usize,
}

/// The kind of a connector error.
///
/// The library opened is checked to be of this library's version, but a
/// returned error's kind is still read as an integer, so that a kind not
/// declared here is not undefined behaviour.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "the library constructs the kinds, which cross to Java by value"
)]
pub enum ScalardbAnalyticsConnectorErrorKind {
    InvalidSettings = 1,
    Connection = 2,
    Authentication = 3,
    PermissionDenied = 4,
    InvalidRequest = 5,
    InvalidState = 6,
    DoesNotExist = 7,
    SchemaMismatch = 8,
    NotFound = 9,
    Data = 10,
    Cancellation = 11,
    Timeout = 12,
    Resource = 13,
    DataSource = 14,
    Internal = 15,
}

/// A connector error.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorError {
    pub kind: ScalardbAnalyticsConnectorErrorKind,
    pub retryable: bool,
    pub message: ScalardbAnalyticsConnectorString,
    pub data_source_code: ScalardbAnalyticsConnectorString,
    pub data_source_message: ScalardbAnalyticsConnectorString,
    pub diagnostics: *const ScalardbAnalyticsConnectorDiagnostic,
    pub diagnostic_count: usize,
}

// Metadata results. An enumerated field or truth value is an integer type,
// as in the header: an output value outside its constants means a newer
// contract, which the reader reports instead of assuming it cannot occur.

/// A truth value in a structure: 0 or 1.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorBool(pub u8);

/// Whether a list entry is an item or a range whose list could not be read.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScalardbAnalyticsConnectorListedState(pub u32);

impl ScalardbAnalyticsConnectorListedState {
    pub const ITEM: Self = Self(1);
    pub const UNREADABLE: Self = Self(2);
}

/// A sequence of names: a namespace, a table, or a list of column names.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorNames {
    pub names: *const ScalardbAnalyticsConnectorString,
    pub name_count: usize,
}

/// One namespace list entry.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorNamespaceEntry {
    pub state: ScalardbAnalyticsConnectorListedState,
    pub namespace: ScalardbAnalyticsConnectorNames,
    pub scope: ScalardbAnalyticsConnectorNames,
    pub reason: ScalardbAnalyticsConnectorString,
}

/// The result of a namespace list, freed with `namespace_list_free`.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorNamespaceList {
    pub entries: *const ScalardbAnalyticsConnectorNamespaceEntry,
    pub entry_count: usize,
}

/// The kind of table the source distinguishes; Java reads its value.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorTableKind(pub u32);

/// One table list entry.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorTableEntry {
    pub state: ScalardbAnalyticsConnectorListedState,
    pub table: ScalardbAnalyticsConnectorNames,
    pub kind: ScalardbAnalyticsConnectorTableKind,
    pub other_kind: ScalardbAnalyticsConnectorString,
    pub scope: ScalardbAnalyticsConnectorNames,
    pub reason: ScalardbAnalyticsConnectorString,
}

/// The result of a table list, freed with `table_list_free`.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorTableList {
    pub entries: *const ScalardbAnalyticsConnectorTableEntry,
    pub entry_count: usize,
}

/// The state of one requested table.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScalardbAnalyticsConnectorTableRecordState(pub u32);

impl ScalardbAnalyticsConnectorTableRecordState {
    pub const COMPLETE: Self = Self(1);
    pub const INCOMPLETE: Self = Self(2);
    pub const DOES_NOT_EXIST: Self = Self(3);
    pub const PERMISSION_DENIED: Self = Self(4);
    pub const NOT_FOUND: Self = Self(5);
}

/// Whether the connector read an item, could not read it, or never offers it.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScalardbAnalyticsConnectorReportedState(pub u32);

impl ScalardbAnalyticsConnectorReportedState {
    pub const VALUE: Self = Self(1);
    pub const MISSING: Self = Self(2);
    pub const NOT_OFFERED: Self = Self(3);
}

/// A reported text item.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorReportedText {
    pub state: ScalardbAnalyticsConnectorReportedState,
    pub value: ScalardbAnalyticsConnectorString,
    pub missing_reason: ScalardbAnalyticsConnectorString,
}

/// How a column's type was observed.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScalardbAnalyticsConnectorColumnTypeState(pub u32);

impl ScalardbAnalyticsConnectorColumnTypeState {
    pub const MAPPED: Self = Self(1);
    pub const UNSUPPORTED: Self = Self(2);
    pub const UNREAD: Self = Self(3);
}

/// The kind of an Analytics type. Only the kinds with parameters are named
/// here; Java reads the others' values.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScalardbAnalyticsConnectorAnalyticsTypeKind(pub u32);

impl ScalardbAnalyticsConnectorAnalyticsTypeKind {
    pub const DECIMAL: Self = Self(8);
    pub const ARRAY: Self = Self(17);
    pub const MAP: Self = Self(18);
    pub const STRUCT: Self = Self(19);
    pub const ENUM: Self = Self(22);
}

/// A named, nullable field of a `STRUCT` Analytics type.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorAnalyticsField {
    pub name: ScalardbAnalyticsConnectorString,
    pub data_type: *const ScalardbAnalyticsConnectorAnalyticsType,
    pub nullable: ScalardbAnalyticsConnectorBool,
}

/// An Analytics type with the parameters of its kind.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorAnalyticsType {
    pub kind: ScalardbAnalyticsConnectorAnalyticsTypeKind,
    pub decimal_precision: u8,
    pub decimal_scale: i8,
    pub element_type: *const ScalardbAnalyticsConnectorAnalyticsType,
    pub element_nullable: ScalardbAnalyticsConnectorBool,
    pub key_type: *const ScalardbAnalyticsConnectorAnalyticsType,
    pub value_type: *const ScalardbAnalyticsConnectorAnalyticsType,
    pub value_nullable: ScalardbAnalyticsConnectorBool,
    pub fields: *const ScalardbAnalyticsConnectorAnalyticsField,
    pub field_count: usize,
    pub members: *const ScalardbAnalyticsConnectorString,
    pub member_count: usize,
}

/// Why a column's Data Source type has no Analytics type; Java reads its
/// value.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorUnsupportedReason(pub u32);

/// One column of a table.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorColumn {
    pub name: ScalardbAnalyticsConnectorString,
    pub ordinal: u32,
    pub nullable: ScalardbAnalyticsConnectorBool,
    pub source_id: ScalardbAnalyticsConnectorReportedText,
    pub type_state: ScalardbAnalyticsConnectorColumnTypeState,
    pub data_source_type: ScalardbAnalyticsConnectorString,
    pub analytics_type: ScalardbAnalyticsConnectorAnalyticsType,
    pub unsupported_reason: ScalardbAnalyticsConnectorUnsupportedReason,
    pub unread_reason: ScalardbAnalyticsConnectorString,
}

/// The kind of a constraint.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScalardbAnalyticsConnectorConstraintKind(pub u32);

impl ScalardbAnalyticsConnectorConstraintKind {
    pub const PRIMARY_KEY: Self = Self(1);
    pub const UNIQUE: Self = Self(2);
    pub const FOREIGN_KEY: Self = Self(3);
    pub const CHECK: Self = Self(4);
}

/// Whether uniqueness comes from a declared constraint or a unique index;
/// Java reads its value.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct ScalardbAnalyticsConnectorUniqueKind(pub u32);

/// One constraint of a table.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorConstraint {
    pub name: ScalardbAnalyticsConnectorString,
    pub enforced: ScalardbAnalyticsConnectorBool,
    pub kind: ScalardbAnalyticsConnectorConstraintKind,
    pub columns: ScalardbAnalyticsConnectorNames,
    pub unique_kind: ScalardbAnalyticsConnectorUniqueKind,
    pub condition: ScalardbAnalyticsConnectorString,
    pub referenced_table: ScalardbAnalyticsConnectorNames,
    pub referenced_columns: ScalardbAnalyticsConnectorNames,
    pub expression: ScalardbAnalyticsConnectorString,
}

/// Source-independent metadata for one table that exists.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorTableMetadata {
    pub table: ScalardbAnalyticsConnectorNames,
    pub kind: ScalardbAnalyticsConnectorTableKind,
    pub other_kind: ScalardbAnalyticsConnectorString,
    pub source_id: ScalardbAnalyticsConnectorReportedText,
    pub columns: *const ScalardbAnalyticsConnectorColumn,
    pub column_count: usize,
    pub columns_may_be_hidden: ScalardbAnalyticsConnectorBool,
    pub constraints_state: ScalardbAnalyticsConnectorReportedState,
    pub constraints_missing_reason: ScalardbAnalyticsConnectorString,
    pub constraints: *const ScalardbAnalyticsConnectorConstraint,
    pub constraint_count: usize,
}

/// A JSON document as text.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorJson {
    pub text: ScalardbAnalyticsConnectorString,
}

/// A connector's source metadata for one table.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorSourceMetadata {
    pub connector: ScalardbAnalyticsConnectorString,
    pub document: ScalardbAnalyticsConnectorJson,
}

/// The result for one requested table.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorTableRecord {
    pub state: ScalardbAnalyticsConnectorTableRecordState,
    pub table: ScalardbAnalyticsConnectorNames,
    pub table_metadata: *const ScalardbAnalyticsConnectorTableMetadata,
    pub source_metadata: *const ScalardbAnalyticsConnectorSourceMetadata,
    pub read_at_microseconds: i64,
    pub reason: ScalardbAnalyticsConnectorString,
}

/// A named, versioned component; absent when `name` has a null `data`.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorComponent {
    pub name: ScalardbAnalyticsConnectorString,
    pub version: ScalardbAnalyticsConnectorString,
}

/// How a table metadata request was retrieved.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorRetrieval {
    pub connector: ScalardbAnalyticsConnectorComponent,
    pub adbc_driver: ScalardbAnalyticsConnectorComponent,
    pub library_version: ScalardbAnalyticsConnectorString,
}

/// The result of a table metadata request, freed with
/// `table_metadata_result_free`.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorTableMetadataResult {
    pub records: *const ScalardbAnalyticsConnectorTableRecord,
    pub record_count: usize,
    pub retrieval: ScalardbAnalyticsConnectorRetrieval,
}

/// The Arrow C stream interface's stream, which the header copies from the
/// Arrow specification (<https://arrow.apache.org/docs/format/CStreamInterface.html>)
/// rather than generating it; the `c_header` test compares its members with
/// that copy. A stream whose `release` is null is released.
#[repr(C)]
pub struct ArrowArrayStream {
    pub get_schema:
        Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut ArrowSchema) -> c_int>,
    pub get_next:
        Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int>,
    pub get_last_error:
        Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream) -> *const c_char>,
    pub release: Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream)>,
    pub private_data: *mut c_void,
}

// Types that are opaque here. They are written out, not generated by a
// macro, so that cbindgen sees them.

/// The Arrow C data interface's array, opaque here.
pub struct ArrowArray {
    _private: [u8; 0],
}

/// The Arrow C data interface's schema, opaque here.
pub struct ArrowSchema {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorCancellation`, opaque here.
pub struct ScalardbAnalyticsConnectorCancellation {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorDataSource`, opaque here.
pub struct ScalardbAnalyticsConnectorDataSource {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorDiagnostic`, opaque here.
pub struct ScalardbAnalyticsConnectorDiagnostic {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorOperation`, opaque here.
pub struct ScalardbAnalyticsConnectorOperation {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorPushdownResult`, opaque here.
pub struct ScalardbAnalyticsConnectorPushdownResult {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorRemoteExecution`, opaque here.
pub struct ScalardbAnalyticsConnectorRemoteExecution {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorSession`, opaque here.
pub struct ScalardbAnalyticsConnectorSession {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorSourceMetadataDifferences`, opaque here.
pub struct ScalardbAnalyticsConnectorSourceMetadataDifferences {
    _private: [u8; 0],
}

/// `ScalardbAnalyticsConnectorTableMetadataDifferences`, opaque here.
pub struct ScalardbAnalyticsConnectorTableMetadataDifferences {
    _private: [u8; 0],
}

/// The table of C API functions that `scalardb_analytics_connector_api` returns.
#[repr(C)]
pub struct ScalardbAnalyticsConnectorApi {
    pub static_information: extern "C" fn() -> ScalardbAnalyticsConnectorString,
    pub library_initialize: unsafe extern "C" fn(
        settings: *const ScalardbAnalyticsConnectorLibrarySettings,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub library_shutdown: extern "C" fn() -> *mut ScalardbAnalyticsConnectorError,
    pub data_source_open: unsafe extern "C" fn(
        connector: *const c_char,
        options: *const ScalardbAnalyticsConnectorOption,
        option_count: usize,
        connection_timeout_milliseconds: u64,
        out_data_source: *mut *mut ScalardbAnalyticsConnectorDataSource,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub data_source_close:
        unsafe extern "C" fn(data_source: *mut ScalardbAnalyticsConnectorDataSource),
    pub session_open: unsafe extern "C" fn(
        data_source: *const ScalardbAnalyticsConnectorDataSource,
        out_session: *mut *mut ScalardbAnalyticsConnectorSession,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub session_close: unsafe extern "C" fn(session: *mut ScalardbAnalyticsConnectorSession),
    pub plan_pushdown: unsafe extern "C" fn(
        session: *const ScalardbAnalyticsConnectorSession,
        offered_plan: ScalardbAnalyticsConnectorBytes,
        out_result: *mut *mut ScalardbAnalyticsConnectorPushdownResult,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub pushdown_result_is_planned:
        unsafe extern "C" fn(result: *const ScalardbAnalyticsConnectorPushdownResult) -> bool,
    pub pushdown_result_unsupported_reason:
        unsafe extern "C" fn(
            result: *const ScalardbAnalyticsConnectorPushdownResult,
        ) -> ScalardbAnalyticsConnectorString,
    pub pushdown_result_remote_plan: unsafe extern "C" fn(
        result: *const ScalardbAnalyticsConnectorPushdownResult,
    ) -> ScalardbAnalyticsConnectorBytes,
    pub pushdown_result_local_plan: unsafe extern "C" fn(
        result: *const ScalardbAnalyticsConnectorPushdownResult,
    ) -> ScalardbAnalyticsConnectorBytes,
    pub pushdown_result_remote_execution:
        unsafe extern "C" fn(
            result: *const ScalardbAnalyticsConnectorPushdownResult,
            out_remote_execution: *mut *mut ScalardbAnalyticsConnectorRemoteExecution,
        ) -> *mut ScalardbAnalyticsConnectorError,
    pub pushdown_result_free:
        unsafe extern "C" fn(result: *mut ScalardbAnalyticsConnectorPushdownResult),
    pub remote_execution_encode: unsafe extern "C" fn(
        remote_execution: *const ScalardbAnalyticsConnectorRemoteExecution,
        out_bytes: *mut ScalardbAnalyticsConnectorOwnedBytes,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub remote_execution_restore: unsafe extern "C" fn(
        session: *const ScalardbAnalyticsConnectorSession,
        bytes: ScalardbAnalyticsConnectorBytes,
        out_remote_execution: *mut *mut ScalardbAnalyticsConnectorRemoteExecution,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub remote_execution_free:
        unsafe extern "C" fn(remote_execution: *mut ScalardbAnalyticsConnectorRemoteExecution),
    pub read_start: unsafe extern "C" fn(
        session: *const ScalardbAnalyticsConnectorSession,
        remote_execution: *const ScalardbAnalyticsConnectorRemoteExecution,
        timeout_milliseconds: u64,
        out_operation: *mut *mut ScalardbAnalyticsConnectorOperation,
        out_stream: *mut ArrowArrayStream,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub cancellation_create: unsafe extern "C" fn(
        out_cancellation: *mut *mut ScalardbAnalyticsConnectorCancellation,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub cancellation_cancel: unsafe extern "C" fn(
        cancellation: *const ScalardbAnalyticsConnectorCancellation,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub cancellation_free:
        unsafe extern "C" fn(cancellation: *mut ScalardbAnalyticsConnectorCancellation),
    pub namespace_list: unsafe extern "C" fn(
        session: *const ScalardbAnalyticsConnectorSession,
        namespaces: *const ScalardbAnalyticsConnectorNameFilter,
        timeout_milliseconds: u64,
        cancellation: *const ScalardbAnalyticsConnectorCancellation,
        out_list: *mut *mut ScalardbAnalyticsConnectorNamespaceList,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub namespace_list_free:
        unsafe extern "C" fn(list: *mut ScalardbAnalyticsConnectorNamespaceList),
    pub table_list: unsafe extern "C" fn(
        session: *const ScalardbAnalyticsConnectorSession,
        namespaces: *const ScalardbAnalyticsConnectorNameFilter,
        tables: *const ScalardbAnalyticsConnectorNameFilter,
        timeout_milliseconds: u64,
        cancellation: *const ScalardbAnalyticsConnectorCancellation,
        out_list: *mut *mut ScalardbAnalyticsConnectorTableList,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub table_list_free: unsafe extern "C" fn(list: *mut ScalardbAnalyticsConnectorTableList),
    pub table_metadata: unsafe extern "C" fn(
        session: *const ScalardbAnalyticsConnectorSession,
        tables: *const ScalardbAnalyticsConnectorNames,
        table_count: usize,
        timeout_milliseconds: u64,
        cancellation: *const ScalardbAnalyticsConnectorCancellation,
        out_result: *mut *mut ScalardbAnalyticsConnectorTableMetadataResult,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub table_metadata_result_free:
        unsafe extern "C" fn(result: *mut ScalardbAnalyticsConnectorTableMetadataResult),
    pub table_metadata_compare: unsafe extern "C" fn(
        before: *const ScalardbAnalyticsConnectorTableMetadata,
        after: *const ScalardbAnalyticsConnectorTableMetadata,
        out_differences: *mut *mut ScalardbAnalyticsConnectorTableMetadataDifferences,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub table_metadata_differences_free:
        unsafe extern "C" fn(differences: *mut ScalardbAnalyticsConnectorTableMetadataDifferences),
    pub source_metadata_compare: unsafe extern "C" fn(
        before: *const ScalardbAnalyticsConnectorSourceMetadata,
        after: *const ScalardbAnalyticsConnectorSourceMetadata,
        out_differences: *mut *mut ScalardbAnalyticsConnectorSourceMetadataDifferences,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub source_metadata_differences_free:
        unsafe extern "C" fn(differences: *mut ScalardbAnalyticsConnectorSourceMetadataDifferences),
    pub operation_cancel: unsafe extern "C" fn(
        operation: *const ScalardbAnalyticsConnectorOperation,
    ) -> *mut ScalardbAnalyticsConnectorError,
    pub operation_error: unsafe extern "C" fn(
        operation: *const ScalardbAnalyticsConnectorOperation,
    ) -> *const ScalardbAnalyticsConnectorError,
    pub operation_close: unsafe extern "C" fn(operation: *mut ScalardbAnalyticsConnectorOperation),
    pub error_free: unsafe extern "C" fn(error: *mut ScalardbAnalyticsConnectorError),
    pub owned_bytes_free: unsafe extern "C" fn(bytes: ScalardbAnalyticsConnectorOwnedBytes),
    pub library_is_initialized: extern "C" fn() -> bool,
}

/// The type of the one function the library exports.
pub type ApiFunction = unsafe extern "C" fn() -> *const ScalardbAnalyticsConnectorApi;

/// The name of the one function the library exports, NUL-terminated.
pub const API_FUNCTION: &[u8] = b"scalardb_analytics_connector_api\0";
