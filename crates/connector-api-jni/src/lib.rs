//! The JNI layer of the Java binding (`bindings/java`), `libconnector_api_jni`.
//!
//! The library is one more caller of the C API. It contains no Connectors or
//! runtime: it opens `libconnector_api` at run time from the path the Java
//! binding gives ([`loader`]), and each entry point converts its Java
//! arguments to C values, calls the function of the same name in the table
//! that `scalardb_analytics_connector_api` returns, and converts the result
//! back. Because the C API is reached only through the opened file, a
//! process that also loads the DuckDB extension can share one
//! `libconnector_api`, which needs no JNI code.
//!
//! The entry points are the static native methods of the binding's
//! package-private class `com.scalar.db.analytics.connector.NativeMethods`,
//! exported under the names the JVM resolves them by. A failed call throws a
//! Java exception as [`failure`] describes. C API handles cross to Java as
//! [`handle`] describes. The C declarations used are mirrored from the header
//! in [`ffi`].

mod cancellation;
mod data_source;
mod failure;
mod ffi;
mod handle;
mod library;
mod loader;
mod metadata;
mod pushdown;
mod read;
mod session;
