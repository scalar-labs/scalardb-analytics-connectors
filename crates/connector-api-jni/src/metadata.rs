//! Metadata requests: the namespace list, the table list, and table metadata.
//!
//! Each entry point converts its Java arguments, calls the C API function of
//! the same name, converts the whole result tree to Java objects, and frees
//! the tree before returning, so Java never holds a C result. The tree is
//! owned by an [`Owned`] guard from the moment the call returns, so it is
//! freed exactly once whether the conversion succeeds, fails, throws a Java
//! exception, or panics.
//!
//! The Java objects are made by the static methods of the package-private
//! class `com.scalar.db.analytics.connector.NativeMetadata`. This library
//! reads a structure's fields by its state, and rejects a state outside the
//! header's constants, which "Metadata structures" in the connector contract
//! calls a newer contract, as an `internal` error. Values that only select a
//! Java enumeration constant, such as a table kind, cross as integers and are
//! checked by Java in the same way.
//!
//! The Java `Session` passes an open session handle and, when given, an open
//! cancellation handle, holding both guards ([`crate::handle`]) for the call.

use std::{
    ffi::{CString, c_char},
    ptr, slice,
};

use jni::{
    Env, EnvUnowned, jni_sig, jni_str,
    objects::{JClass, JObject, JObjectArray, JString, JValue},
    signature::MethodSignature,
    strings::JNIStr,
    sys::jlong,
};

use crate::{
    failure::{self, Failure, ReturnedError, ThrowConnectorException, api},
    ffi::{
        ScalardbAnalyticsConnectorAnalyticsField, ScalardbAnalyticsConnectorAnalyticsType,
        ScalardbAnalyticsConnectorAnalyticsTypeKind as TypeKind, ScalardbAnalyticsConnectorBool,
        ScalardbAnalyticsConnectorCancellation, ScalardbAnalyticsConnectorColumn,
        ScalardbAnalyticsConnectorColumnTypeState as TypeState,
        ScalardbAnalyticsConnectorComponent, ScalardbAnalyticsConnectorConstraint,
        ScalardbAnalyticsConnectorConstraintKind as ConstraintKind,
        ScalardbAnalyticsConnectorListedState as ListedState, ScalardbAnalyticsConnectorNameFilter,
        ScalardbAnalyticsConnectorNames, ScalardbAnalyticsConnectorNamespaceEntry,
        ScalardbAnalyticsConnectorReportedState as ReportedState,
        ScalardbAnalyticsConnectorReportedText, ScalardbAnalyticsConnectorSession,
        ScalardbAnalyticsConnectorString, ScalardbAnalyticsConnectorTableEntry,
        ScalardbAnalyticsConnectorTableMetadata, ScalardbAnalyticsConnectorTableMetadataResult,
        ScalardbAnalyticsConnectorTableRecord,
        ScalardbAnalyticsConnectorTableRecordState as RecordState,
    },
    handle,
};

/// Local references a frame is sized for; a frame grows when it needs more.
const FRAME: usize = 16;

/// The deepest Analytics type converted. The conversion recurses on the
/// calling Java thread's stack, which a JNI library cannot grow, so a deeper
/// type is refused rather than risking an overflow that would end the JVM.
const MAX_TYPE_DEPTH: usize = 64;

/// `NativeMethods.namespaceList(long session, String[] namespaces, long timeoutMilliseconds, long cancellation)`:
/// calls `namespace_list` and returns a `NamespaceEntry[]`.
///
/// A null filter matches every name; a cancellation of 0 is none.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_namespaceList<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
    namespaces: JObjectArray<'local, JString<'local>>,
    timeout_milliseconds: jlong,
    cancellation: jlong,
) -> JObject<'local> {
    env.with_env(|env| -> Result<JObject<'local>, Failure> {
        let namespaces = Filter::read(env, &namespaces, "a namespace name")?;
        let api = api()?;
        let mut list = ptr::null_mut();
        // SAFETY: Java passes an open session and an open cancellation or 0,
        // neither closed during the call; the filter and its text outlive
        // the call; and the output is writable.
        let error = unsafe {
            (api.namespace_list)(
                handle::from_java::<ScalardbAnalyticsConnectorSession>(session),
                Filter::as_ptr(namespaces.as_ref()),
                timeout_milliseconds as u64,
                handle::from_java::<ScalardbAnalyticsConnectorCancellation>(cancellation),
                &mut list,
            )
        };
        // Owned before the error is looked at, so that a result is freed
        // even if one came with an error, which the C API never does.
        let list = Owned::new(list, api.namespace_list_free);
        ReturnedError::check(api, error)?;
        let list = list.get("namespace list")?;
        // SAFETY: the entries live as long as `list`, which outlives them here.
        let entries = unsafe { c_slice(list.entries, list.entry_count, "namespace entries") }?;
        Ok(array(
            env,
            jni_str!("com/scalar/db/analytics/connector/NamespaceEntry"),
            entries,
            namespace_entry,
        )?
        .into())
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.tableList(long session, String[] namespaces, String[] tables, long timeoutMilliseconds, long cancellation)`:
/// calls `table_list` and returns a `TableEntry[]`.
///
/// A null filter matches every name; a cancellation of 0 is none.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_tableList<'local>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
    namespaces: JObjectArray<'local, JString<'local>>,
    tables: JObjectArray<'local, JString<'local>>,
    timeout_milliseconds: jlong,
    cancellation: jlong,
) -> JObject<'local> {
    env.with_env(|env| -> Result<JObject<'local>, Failure> {
        let namespaces = Filter::read(env, &namespaces, "a namespace name")?;
        let tables = Filter::read(env, &tables, "a table name")?;
        let api = api()?;
        let mut list = ptr::null_mut();
        // SAFETY: as in `namespaceList`.
        let error = unsafe {
            (api.table_list)(
                handle::from_java::<ScalardbAnalyticsConnectorSession>(session),
                Filter::as_ptr(namespaces.as_ref()),
                Filter::as_ptr(tables.as_ref()),
                timeout_milliseconds as u64,
                handle::from_java::<ScalardbAnalyticsConnectorCancellation>(cancellation),
                &mut list,
            )
        };
        let list = Owned::new(list, api.table_list_free);
        ReturnedError::check(api, error)?;
        let list = list.get("table list")?;
        // SAFETY: the entries live as long as `list`, which outlives them here.
        let entries = unsafe { c_slice(list.entries, list.entry_count, "table entries") }?;
        Ok(array(
            env,
            jni_str!("com/scalar/db/analytics/connector/TableEntry"),
            entries,
            table_entry,
        )?
        .into())
    })
    .resolve::<ThrowConnectorException>()
}

/// `NativeMethods.tableMetadata(long session, String[][] tables, long timeoutMilliseconds, long cancellation)`:
/// calls `table_metadata` and returns a `TableMetadataResult`.
///
/// Each element of `tables` is one table's names; a cancellation of 0 is
/// none.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_scalar_db_analytics_connector_NativeMethods_tableMetadata<
    'local,
>(
    mut env: EnvUnowned<'local>,
    _class: JClass<'local>,
    session: jlong,
    tables: JObjectArray<'local, JObjectArray<'local, JString<'local>>>,
    timeout_milliseconds: jlong,
    cancellation: jlong,
) -> JObject<'local> {
    env.with_env(|env| -> Result<JObject<'local>, Failure> {
        let count = tables.len(env)?;
        let mut texts = Vec::with_capacity(count);
        for index in 0..count {
            let names = env.with_local_frame(FRAME, |env| -> Result<_, Failure> {
                let names = tables.get_element(env, index)?;
                Ok(Filter::read(env, &names, "a table name")?
                    .map_or_else(Vec::new, |filter| filter.texts))
            })?;
            texts.push(names);
        }
        let views: Vec<Vec<ScalardbAnalyticsConnectorString>> = texts
            .iter()
            .map(|names| {
                names
                    .iter()
                    .map(|name| ScalardbAnalyticsConnectorString {
                        data: name.as_ptr(),
                        length: name.as_bytes().len(),
                    })
                    .collect()
            })
            .collect();
        let names: Vec<ScalardbAnalyticsConnectorNames> = views
            .iter()
            .map(|names| ScalardbAnalyticsConnectorNames {
                names: names.as_ptr(),
                name_count: names.len(),
            })
            .collect();
        let api = api()?;
        let mut result = ptr::null_mut();
        // SAFETY: as in `namespaceList`; `names` points to `names.len()`
        // name sequences whose text outlives the call.
        let error = unsafe {
            (api.table_metadata)(
                handle::from_java::<ScalardbAnalyticsConnectorSession>(session),
                names.as_ptr(),
                names.len(),
                timeout_milliseconds as u64,
                handle::from_java::<ScalardbAnalyticsConnectorCancellation>(cancellation),
                &mut result,
            )
        };
        let result = Owned::new(result, api.table_metadata_result_free);
        ReturnedError::check(api, error)?;
        table_metadata_result(env, result.get("table metadata result")?)
    })
    .resolve::<ThrowConnectorException>()
}

/// A C result tree, freed through its root once, when dropped.
struct Owned<T> {
    root: *mut T,
    free: unsafe extern "C" fn(*mut T),
}

impl<T> Owned<T> {
    /// Takes a root the C API returned, or null, which needs no free.
    fn new(root: *mut T, free: unsafe extern "C" fn(*mut T)) -> Self {
        Self { root, free }
    }

    /// Returns the root; `what` names it in the error for a null one.
    fn get(&self, what: &str) -> Result<&T, Failure> {
        // SAFETY: a non-null root is a live tree until `self` frees it.
        unsafe { self.root.as_ref() }.ok_or_else(|| Failure::Unexpected(format!("no {what}")))
    }
}

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        // SAFETY: the root, or null, came from the C API with this free
        // function, and is freed only here.
        unsafe { (self.free)(self.root) }
    }
}

/// A name filter's text, kept alive for the call it is passed to.
struct Filter {
    texts: Vec<CString>,
    _pointers: Vec<*const c_char>,
    filter: ScalardbAnalyticsConnectorNameFilter,
}

impl Filter {
    /// Reads a Java `String[]`, or `None` for a null array; `name` names an
    /// element in the error for text the C API cannot receive.
    fn read(
        env: &mut Env<'_>,
        names: &JObjectArray<'_, JString<'_>>,
        name: &str,
    ) -> Result<Option<Self>, Failure> {
        if names.is_null() {
            return Ok(None);
        }
        let count = names.len(env)?;
        let mut texts = Vec::with_capacity(count);
        for index in 0..count {
            texts.push(env.with_local_frame(FRAME, |env| -> Result<_, Failure> {
                let text = names.get_element(env, index)?;
                handle::text(env, &text, name)
            })?);
        }
        // The pointers point into the texts' own buffers, which stay put
        // when the vectors move.
        let pointers: Vec<*const c_char> = texts.iter().map(|text| text.as_ptr()).collect();
        let filter = ScalardbAnalyticsConnectorNameFilter {
            names: pointers.as_ptr(),
            name_count: pointers.len(),
        };
        Ok(Some(Self {
            texts,
            _pointers: pointers,
            filter,
        }))
    }

    /// Returns the C filter, valid while `filter` lives, or null for none,
    /// which matches every name.
    fn as_ptr(filter: Option<&Self>) -> *const ScalardbAnalyticsConnectorNameFilter {
        filter.map_or(ptr::null(), |filter| &filter.filter)
    }
}

/// Returns `count` items at `data`; `what` names them in the error for a
/// null pointer with items.
///
/// # Safety
///
/// A non-null `data` points to `count` items that live for `'a`.
unsafe fn c_slice<'a, T>(data: *const T, count: usize, what: &str) -> Result<&'a [T], Failure> {
    if count == 0 {
        return Ok(&[]);
    }
    if data.is_null() {
        return Err(Failure::Unexpected(format!("no {what}")));
    }
    // SAFETY: the caller's guarantee, and `data` is non-null.
    Ok(unsafe { slice::from_raw_parts(data, count) })
}

/// Reads a truth value; `what` names it in the error for another value.
fn truth(value: ScalardbAnalyticsConnectorBool, what: &str) -> Result<bool, Failure> {
    match value.0 {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(unknown(what, u32::from(other))),
    }
}

/// The failure for a value outside the header's constants.
fn unknown(what: &str, value: u32) -> Failure {
    Failure::Unexpected(format!("an unknown {what} {value}"))
}

/// Passes a value that Java maps to an enumeration constant; Java rejects a
/// value outside its constants, which a value above `i32::MAX` is too.
fn code(value: u32) -> JValue<'static> {
    JValue::Int(value as i32)
}

/// Creates a Java string, or null for absent text.
fn optional_string<'local>(
    env: &mut Env<'local>,
    text: ScalardbAnalyticsConnectorString,
) -> Result<JObject<'local>, Failure> {
    Ok(match failure::text(text) {
        Some(text) => env.new_string(text)?.into(),
        None => JObject::null(),
    })
}

/// Creates a Java string from text the structure requires; `what` names it
/// in the error for absent text.
fn string<'local>(
    env: &mut Env<'local>,
    text: ScalardbAnalyticsConnectorString,
    what: &str,
) -> Result<JObject<'local>, Failure> {
    let text = failure::text(text).ok_or_else(|| Failure::Unexpected(format!("no {what}")))?;
    Ok(env.new_string(text)?.into())
}

/// Creates a Java array of `class` with one element made by `element` per
/// item, each in a local frame of its own, so that any number fits.
fn array<'local, T>(
    env: &mut Env<'local>,
    class: &JNIStr,
    items: &[T],
    element: impl for<'frame> Fn(&mut Env<'frame>, &T) -> Result<JObject<'frame>, Failure>,
) -> Result<JObjectArray<'local>, Failure> {
    let length = i32::try_from(items.len())
        .map_err(|_| Failure::Unexpected(format!("{} items in one array", items.len())))?;
    let array = env.new_object_array(length, class, JObject::null())?;
    for (index, item) in items.iter().enumerate() {
        env.with_local_frame(FRAME, |env| -> Result<(), Failure> {
            let element = element(env, item)?;
            array.set_element(env, index, &element)?;
            Ok(())
        })?;
    }
    Ok(array)
}

/// Creates a Java `String[]` of names, each of which is required; `what`
/// names the sequence in errors.
fn names<'local>(
    env: &mut Env<'local>,
    names: ScalardbAnalyticsConnectorNames,
    what: &str,
) -> Result<JObject<'local>, Failure> {
    // SAFETY: names in a result tree live as long as the tree, which the
    // caller holds.
    let items = unsafe { c_slice(names.names, names.name_count, what) }?;
    Ok(
        array(env, jni_str!("java/lang/String"), items, |env, name| {
            string(env, *name, what)
        })?
        .into(),
    )
}

/// Calls a static method of `NativeMetadata` that returns an object.
fn make<'local>(
    env: &mut Env<'local>,
    name: &JNIStr,
    signature: &MethodSignature<'_, '_>,
    args: &[JValue<'_>],
) -> Result<JObject<'local>, Failure> {
    Ok(env
        .call_static_method(
            jni_str!("com/scalar/db/analytics/connector/NativeMetadata"),
            name,
            signature,
            args,
        )?
        .l()?)
}

fn namespace_entry<'local>(
    env: &mut Env<'local>,
    entry: &ScalardbAnalyticsConnectorNamespaceEntry,
) -> Result<JObject<'local>, Failure> {
    match entry.state {
        ListedState::ITEM => {
            let namespace = names(env, entry.namespace, "namespace names")?;
            make(
                env,
                jni_str!("namespaceItem"),
                &jni_sig!(
                    "([Ljava/lang/String;)Lcom/scalar/db/analytics/connector/NamespaceEntry;"
                ),
                &[JValue::Object(&namespace)],
            )
        }
        ListedState::UNREADABLE => {
            let scope = names(env, entry.scope, "unreadable scope names")?;
            let reason = string(env, entry.reason, "unreadable reason")?;
            make(
                env,
                jni_str!("namespaceUnreadable"),
                &jni_sig!(
                    "([Ljava/lang/String;Ljava/lang/String;)Lcom/scalar/db/analytics/connector/NamespaceEntry;"
                ),
                &[JValue::Object(&scope), JValue::Object(&reason)],
            )
        }
        ListedState(other) => Err(unknown("list entry state", other)),
    }
}

fn table_entry<'local>(
    env: &mut Env<'local>,
    entry: &ScalardbAnalyticsConnectorTableEntry,
) -> Result<JObject<'local>, Failure> {
    match entry.state {
        ListedState::ITEM => {
            let table = names(env, entry.table, "table names")?;
            let other_kind = optional_string(env, entry.other_kind)?;
            make(
                env,
                jni_str!("tableItem"),
                &jni_sig!(
                    "([Ljava/lang/String;ILjava/lang/String;)Lcom/scalar/db/analytics/connector/TableEntry;"
                ),
                &[
                    JValue::Object(&table),
                    code(entry.kind.0),
                    JValue::Object(&other_kind),
                ],
            )
        }
        ListedState::UNREADABLE => {
            let scope = names(env, entry.scope, "unreadable scope names")?;
            let reason = string(env, entry.reason, "unreadable reason")?;
            make(
                env,
                jni_str!("tableUnreadable"),
                &jni_sig!(
                    "([Ljava/lang/String;Ljava/lang/String;)Lcom/scalar/db/analytics/connector/TableEntry;"
                ),
                &[JValue::Object(&scope), JValue::Object(&reason)],
            )
        }
        ListedState(other) => Err(unknown("list entry state", other)),
    }
}

fn table_metadata_result<'local>(
    env: &mut Env<'local>,
    result: &ScalardbAnalyticsConnectorTableMetadataResult,
) -> Result<JObject<'local>, Failure> {
    // SAFETY: the records live as long as `result`, which the caller holds.
    let records = unsafe { c_slice(result.records, result.record_count, "table records") }?;
    let records: JObject<'local> = array(
        env,
        jni_str!("com/scalar/db/analytics/connector/TableRecord"),
        records,
        table_record,
    )?
    .into();
    let retrieval = &result.retrieval;
    let connector_name = string(env, retrieval.connector.name, "connector name")?;
    let connector_version = string(env, retrieval.connector.version, "connector version")?;
    let (adbc_driver_name, adbc_driver_version) = optional_component(env, &retrieval.adbc_driver)?;
    let library_version = string(env, retrieval.library_version, "library version")?;
    make(
        env,
        jni_str!("tableMetadataResult"),
        &jni_sig!(
            "([Lcom/scalar/db/analytics/connector/TableRecord;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Lcom/scalar/db/analytics/connector/TableMetadataResult;"
        ),
        &[
            JValue::Object(&records),
            JValue::Object(&connector_name),
            JValue::Object(&connector_version),
            JValue::Object(&adbc_driver_name),
            JValue::Object(&adbc_driver_version),
            JValue::Object(&library_version),
        ],
    )
}

/// Returns an optional component's name and version, both null when it is
/// absent.
fn optional_component<'local>(
    env: &mut Env<'local>,
    component: &ScalardbAnalyticsConnectorComponent,
) -> Result<(JObject<'local>, JObject<'local>), Failure> {
    if component.name.data.is_null() {
        return Ok((JObject::null(), JObject::null()));
    }
    Ok((
        string(env, component.name, "ADBC driver name")?,
        string(env, component.version, "ADBC driver version")?,
    ))
}

fn table_record<'local>(
    env: &mut Env<'local>,
    record: &ScalardbAnalyticsConnectorTableRecord,
) -> Result<JObject<'local>, Failure> {
    let table = names(env, record.table, "table names")?;
    match record.state {
        RecordState::COMPLETE | RecordState::INCOMPLETE => {
            // SAFETY: a read record's metadata lives as long as the record.
            let (Some(table_metadata), Some(source_metadata)) = (unsafe {
                (
                    record.table_metadata.as_ref(),
                    record.source_metadata.as_ref(),
                )
            }) else {
                return Err(Failure::Unexpected(
                    "a read table record without its metadata".into(),
                ));
            };
            let table_metadata = self::table_metadata(env, table_metadata)?;
            let connector = string(env, source_metadata.connector, "source metadata connector")?;
            let document = string(
                env,
                source_metadata.document.text,
                "source metadata document",
            )?;
            make(
                env,
                jni_str!("readRecord"),
                &jni_sig!(
                    "(Z[Ljava/lang/String;Lcom/scalar/db/analytics/connector/TableMetadata;Ljava/lang/String;Ljava/lang/String;J)Lcom/scalar/db/analytics/connector/TableRecord;"
                ),
                &[
                    JValue::Bool(record.state == RecordState::COMPLETE),
                    JValue::Object(&table),
                    JValue::Object(&table_metadata),
                    JValue::Object(&connector),
                    JValue::Object(&document),
                    JValue::Long(record.read_at_microseconds),
                ],
            )
        }
        RecordState::DOES_NOT_EXIST => make(
            env,
            jni_str!("doesNotExist"),
            &jni_sig!("([Ljava/lang/String;)Lcom/scalar/db/analytics/connector/TableRecord;"),
            &[JValue::Object(&table)],
        ),
        RecordState::PERMISSION_DENIED => {
            let reason = string(env, record.reason, "permission denied reason")?;
            make(
                env,
                jni_str!("permissionDenied"),
                &jni_sig!(
                    "([Ljava/lang/String;Ljava/lang/String;)Lcom/scalar/db/analytics/connector/TableRecord;"
                ),
                &[JValue::Object(&table), JValue::Object(&reason)],
            )
        }
        RecordState::NOT_FOUND => {
            let reason = string(env, record.reason, "not found reason")?;
            make(
                env,
                jni_str!("notFound"),
                &jni_sig!(
                    "([Ljava/lang/String;Ljava/lang/String;)Lcom/scalar/db/analytics/connector/TableRecord;"
                ),
                &[JValue::Object(&table), JValue::Object(&reason)],
            )
        }
        RecordState(other) => Err(unknown("table record state", other)),
    }
}

fn table_metadata<'local>(
    env: &mut Env<'local>,
    metadata: &ScalardbAnalyticsConnectorTableMetadata,
) -> Result<JObject<'local>, Failure> {
    let table = names(env, metadata.table, "table names")?;
    let other_kind = optional_string(env, metadata.other_kind)?;
    let source_id = reported_text(env, &metadata.source_id)?;
    // SAFETY: the columns live as long as the metadata, which the caller
    // holds.
    let columns = unsafe { c_slice(metadata.columns, metadata.column_count, "columns") }?;
    let columns: JObject<'local> = array(
        env,
        jni_str!("com/scalar/db/analytics/connector/Column"),
        columns,
        column,
    )?
    .into();
    let columns_may_be_hidden = truth(
        metadata.columns_may_be_hidden,
        "columns-may-be-hidden value",
    )?;
    let (constraints_missing_reason, constraints) = match metadata.constraints_state {
        ReportedState::VALUE => {
            // SAFETY: as for the columns.
            let constraints = unsafe {
                c_slice(
                    metadata.constraints,
                    metadata.constraint_count,
                    "constraints",
                )
            }?;
            let constraints: JObject<'local> = array(
                env,
                jni_str!("com/scalar/db/analytics/connector/Constraint"),
                constraints,
                constraint,
            )?
            .into();
            (JObject::null(), constraints)
        }
        ReportedState::MISSING => (
            string(
                env,
                metadata.constraints_missing_reason,
                "constraints missing reason",
            )?,
            JObject::null(),
        ),
        ReportedState::NOT_OFFERED => (JObject::null(), JObject::null()),
        ReportedState(other) => return Err(unknown("reported state", other)),
    };
    make(
        env,
        jni_str!("tableMetadata"),
        &jni_sig!(
            "([Ljava/lang/String;ILjava/lang/String;Lcom/scalar/db/analytics/connector/Reported;[Lcom/scalar/db/analytics/connector/Column;ZILjava/lang/String;[Lcom/scalar/db/analytics/connector/Constraint;)Lcom/scalar/db/analytics/connector/TableMetadata;"
        ),
        &[
            JValue::Object(&table),
            code(metadata.kind.0),
            JValue::Object(&other_kind),
            JValue::Object(&source_id),
            JValue::Object(&columns),
            JValue::Bool(columns_may_be_hidden),
            code(metadata.constraints_state.0),
            JValue::Object(&constraints_missing_reason),
            JValue::Object(&constraints),
        ],
    )
}

fn reported_text<'local>(
    env: &mut Env<'local>,
    reported: &ScalardbAnalyticsConnectorReportedText,
) -> Result<JObject<'local>, Failure> {
    let value = optional_string(env, reported.value)?;
    let missing_reason = optional_string(env, reported.missing_reason)?;
    make(
        env,
        jni_str!("reportedText"),
        &jni_sig!(
            "(ILjava/lang/String;Ljava/lang/String;)Lcom/scalar/db/analytics/connector/Reported;"
        ),
        &[
            code(reported.state.0),
            JValue::Object(&value),
            JValue::Object(&missing_reason),
        ],
    )
}

fn column<'local>(
    env: &mut Env<'local>,
    column: &ScalardbAnalyticsConnectorColumn,
) -> Result<JObject<'local>, Failure> {
    let name = string(env, column.name, "column name")?;
    let ordinal = i32::try_from(column.ordinal)
        .map_err(|_| Failure::Unexpected(format!("a column ordinal {}", column.ordinal)))?;
    let nullable = truth(column.nullable, "column nullability")?;
    let source_id = reported_text(env, &column.source_id)?;
    let column_type = match column.type_state {
        TypeState::MAPPED => {
            let data_source_type = string(env, column.data_source_type, "Data Source type")?;
            let analytics_type = analytics_type(env, &column.analytics_type, 1)?;
            make(
                env,
                jni_str!("mappedType"),
                &jni_sig!(
                    "(Ljava/lang/String;Lcom/scalar/db/analytics/connector/AnalyticsType;)Lcom/scalar/db/analytics/connector/ColumnType;"
                ),
                &[
                    JValue::Object(&data_source_type),
                    JValue::Object(&analytics_type),
                ],
            )?
        }
        TypeState::UNSUPPORTED => {
            let data_source_type = string(env, column.data_source_type, "Data Source type")?;
            make(
                env,
                jni_str!("unsupportedType"),
                &jni_sig!("(Ljava/lang/String;I)Lcom/scalar/db/analytics/connector/ColumnType;"),
                &[
                    JValue::Object(&data_source_type),
                    code(column.unsupported_reason.0),
                ],
            )?
        }
        TypeState::UNREAD => {
            let reason = string(env, column.unread_reason, "unread reason")?;
            make(
                env,
                jni_str!("unreadType"),
                &jni_sig!("(Ljava/lang/String;)Lcom/scalar/db/analytics/connector/ColumnType;"),
                &[JValue::Object(&reason)],
            )?
        }
        TypeState(other) => return Err(unknown("column type state", other)),
    };
    make(
        env,
        jni_str!("column"),
        &jni_sig!(
            "(Ljava/lang/String;IZLcom/scalar/db/analytics/connector/Reported;Lcom/scalar/db/analytics/connector/ColumnType;)Lcom/scalar/db/analytics/connector/Column;"
        ),
        &[
            JValue::Object(&name),
            JValue::Int(ordinal),
            JValue::Bool(nullable),
            JValue::Object(&source_id),
            JValue::Object(&column_type),
        ],
    )
}

/// Converts an Analytics type tree whose root is at `depth`, from 1; each
/// node gets a local frame of its own, so that the depth of nesting does not
/// accumulate local references.
fn analytics_type<'local>(
    env: &mut Env<'local>,
    analytics_type: &ScalardbAnalyticsConnectorAnalyticsType,
    depth: usize,
) -> Result<JObject<'local>, Failure> {
    if depth > MAX_TYPE_DEPTH {
        return Err(Failure::Unexpected(format!(
            "an Analytics type nested deeper than {MAX_TYPE_DEPTH} levels, which the Java binding does not convert"
        )));
    }
    env.with_local_frame_returning_local::<_, JObject<'static>, Failure>(FRAME, |env| {
        analytics_type_node(env, analytics_type, depth)
    })
}

fn analytics_type_node<'local>(
    env: &mut Env<'local>,
    analytics_type: &ScalardbAnalyticsConnectorAnalyticsType,
    depth: usize,
) -> Result<JObject<'local>, Failure> {
    // A nested type lives as long as the tree, which the caller holds.
    let nested = |nested: *const ScalardbAnalyticsConnectorAnalyticsType, what: &str| {
        // SAFETY: as above.
        unsafe { nested.as_ref() }.ok_or_else(|| Failure::Unexpected(format!("no {what}")))
    };
    match analytics_type.kind {
        TypeKind::DECIMAL => make(
            env,
            jni_str!("decimalType"),
            &jni_sig!("(II)Lcom/scalar/db/analytics/connector/AnalyticsType;"),
            &[
                JValue::Int(analytics_type.decimal_precision.into()),
                JValue::Int(analytics_type.decimal_scale.into()),
            ],
        ),
        TypeKind::ARRAY => {
            let element = self::analytics_type(
                env,
                nested(analytics_type.element_type, "array element type")?,
                depth + 1,
            )?;
            let element_nullable = truth(analytics_type.element_nullable, "element nullability")?;
            make(
                env,
                jni_str!("arrayType"),
                &jni_sig!(
                    "(Lcom/scalar/db/analytics/connector/AnalyticsType;Z)Lcom/scalar/db/analytics/connector/AnalyticsType;"
                ),
                &[JValue::Object(&element), JValue::Bool(element_nullable)],
            )
        }
        TypeKind::MAP => {
            let key = self::analytics_type(
                env,
                nested(analytics_type.key_type, "map key type")?,
                depth + 1,
            )?;
            let value = self::analytics_type(
                env,
                nested(analytics_type.value_type, "map value type")?,
                depth + 1,
            )?;
            let value_nullable = truth(analytics_type.value_nullable, "value nullability")?;
            make(
                env,
                jni_str!("mapType"),
                &jni_sig!(
                    "(Lcom/scalar/db/analytics/connector/AnalyticsType;Lcom/scalar/db/analytics/connector/AnalyticsType;Z)Lcom/scalar/db/analytics/connector/AnalyticsType;"
                ),
                &[
                    JValue::Object(&key),
                    JValue::Object(&value),
                    JValue::Bool(value_nullable),
                ],
            )
        }
        TypeKind::STRUCT => {
            // SAFETY: the fields live as long as the tree.
            let fields = unsafe {
                c_slice(
                    analytics_type.fields,
                    analytics_type.field_count,
                    "struct fields",
                )
            }?;
            let fields: JObject<'local> = array(
                env,
                jni_str!("com/scalar/db/analytics/connector/AnalyticsType$Field"),
                fields,
                |env, item| field(env, item, depth + 1),
            )?
            .into();
            make(
                env,
                jni_str!("structType"),
                &jni_sig!(
                    "([Lcom/scalar/db/analytics/connector/AnalyticsType$Field;)Lcom/scalar/db/analytics/connector/AnalyticsType;"
                ),
                &[JValue::Object(&fields)],
            )
        }
        TypeKind::ENUM => {
            let members = names(
                env,
                ScalardbAnalyticsConnectorNames {
                    names: analytics_type.members,
                    name_count: analytics_type.member_count,
                },
                "enum members",
            )?;
            make(
                env,
                jni_str!("enumType"),
                &jni_sig!("([Ljava/lang/String;)Lcom/scalar/db/analytics/connector/AnalyticsType;"),
                &[JValue::Object(&members)],
            )
        }
        // A kind without parameters, which Java maps or rejects.
        TypeKind(kind) => make(
            env,
            jni_str!("simpleType"),
            &jni_sig!("(I)Lcom/scalar/db/analytics/connector/AnalyticsType;"),
            &[code(kind)],
        ),
    }
}

/// Converts a struct field whose type is at `depth`.
fn field<'local>(
    env: &mut Env<'local>,
    field: &ScalardbAnalyticsConnectorAnalyticsField,
    depth: usize,
) -> Result<JObject<'local>, Failure> {
    let name = string(env, field.name, "struct field name")?;
    // SAFETY: the field's type lives as long as the tree.
    let data_type = unsafe { field.data_type.as_ref() }
        .ok_or_else(|| Failure::Unexpected("no struct field type".into()))?;
    let data_type = analytics_type(env, data_type, depth)?;
    let nullable = truth(field.nullable, "struct field nullability")?;
    make(
        env,
        jni_str!("field"),
        &jni_sig!(
            "(Ljava/lang/String;Lcom/scalar/db/analytics/connector/AnalyticsType;Z)Lcom/scalar/db/analytics/connector/AnalyticsType$Field;"
        ),
        &[
            JValue::Object(&name),
            JValue::Object(&data_type),
            JValue::Bool(nullable),
        ],
    )
}

fn constraint<'local>(
    env: &mut Env<'local>,
    constraint: &ScalardbAnalyticsConnectorConstraint,
) -> Result<JObject<'local>, Failure> {
    let name = string(env, constraint.name, "constraint name")?;
    let enforced = truth(constraint.enforced, "constraint enforcement")?;
    match constraint.kind {
        ConstraintKind::PRIMARY_KEY => {
            let columns = names(env, constraint.columns, "constraint columns")?;
            make(
                env,
                jni_str!("primaryKey"),
                &jni_sig!(
                    "(Ljava/lang/String;Z[Ljava/lang/String;)Lcom/scalar/db/analytics/connector/Constraint;"
                ),
                &[
                    JValue::Object(&name),
                    JValue::Bool(enforced),
                    JValue::Object(&columns),
                ],
            )
        }
        ConstraintKind::UNIQUE => {
            let columns = names(env, constraint.columns, "constraint columns")?;
            let condition = optional_string(env, constraint.condition)?;
            make(
                env,
                jni_str!("unique"),
                &jni_sig!(
                    "(Ljava/lang/String;Z[Ljava/lang/String;ILjava/lang/String;)Lcom/scalar/db/analytics/connector/Constraint;"
                ),
                &[
                    JValue::Object(&name),
                    JValue::Bool(enforced),
                    JValue::Object(&columns),
                    code(constraint.unique_kind.0),
                    JValue::Object(&condition),
                ],
            )
        }
        ConstraintKind::FOREIGN_KEY => {
            let columns = names(env, constraint.columns, "constraint columns")?;
            let referenced_table = names(env, constraint.referenced_table, "referenced table")?;
            let referenced_columns =
                names(env, constraint.referenced_columns, "referenced columns")?;
            make(
                env,
                jni_str!("foreignKey"),
                &jni_sig!(
                    "(Ljava/lang/String;Z[Ljava/lang/String;[Ljava/lang/String;[Ljava/lang/String;)Lcom/scalar/db/analytics/connector/Constraint;"
                ),
                &[
                    JValue::Object(&name),
                    JValue::Bool(enforced),
                    JValue::Object(&columns),
                    JValue::Object(&referenced_table),
                    JValue::Object(&referenced_columns),
                ],
            )
        }
        ConstraintKind::CHECK => {
            let expression = string(env, constraint.expression, "check expression")?;
            make(
                env,
                jni_str!("check"),
                &jni_sig!(
                    "(Ljava/lang/String;ZLjava/lang/String;)Lcom/scalar/db/analytics/connector/Constraint;"
                ),
                &[
                    JValue::Object(&name),
                    JValue::Bool(enforced),
                    JValue::Object(&expression),
                ],
            )
        }
        ConstraintKind(other) => Err(unknown("constraint kind", other)),
    }
}
