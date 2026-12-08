# Java binding

A Java library, for Java 11 and later, that calls the connector C API
(`crates/connector-api`) from the JVM through JNI. It is a general-purpose
binding, not specific to a Query Engine, and its public API has no Arrow
types.

The native side is two libraries, which the jar carries for each platform:

- `libconnector_api_jni` ([`crates/connector-api-jni`](../../crates/connector-api-jni)),
  a thin JNI library with no Connectors or runtime. It opens
  `libconnector_api` at run time and calls it only through the C API, as the
  DuckDB extension does.
- `libconnector_api` ([`crates/connector-api`](../../crates/connector-api)),
  the connector library, unchanged for Java: it exports only
  `scalardb_analytics_connector_api`.

Because the connector library has no JNI code, a process that also loads the
DuckDB extension can use one copy of it for both.

## Loading and initializing the library

```java
ConnectorLibrary library = ConnectorLibrary.loadBundled();
if (!library.isInitialized()) {
  library.initialize(
      LibrarySettings.builder()
          .adbcDriverDirectory(Paths.get("/opt/adbc-drivers"))
          .odbcDriverDirectory(Paths.get("/opt/odbc-drivers"))
          .build());
}
```

- `ConnectorLibrary.load(Path)` opens an existing `libconnector_api`, such as
  the distribution package's `lib/libconnector_api.so`. Use it when the
  process also loads the DuckDB extension, and give the file the extension
  links, so that the process holds one library instance.
- `ConnectorLibrary.loadBundled()` opens the `libconnector_api` the jar carries
  for the running platform.
- Either way, the JNI library comes from the jar. Both are extracted under the
  directory that the system property
  `scalardb.analytics.connector.extractDirectory` names (by default
  `scalardb-analytics-connector-<user>` in `java.io.tmpdir`), which must be
  owned by the user and writable by no one else, into a subdirectory named by
  each file's SHA-256.
- A JVM opens one `libconnector_api` file, named by its real path: opening the
  same file again returns the same `ConnectorLibrary`, and another file,
  even a copy, is refused. The file must be of the binding's version.
- A JVM loads the binding from one class loader: a second class loader cannot
  load the same JNI library file.
- One component in the process owns initialization and shutdown; the others
  check `isInitialized()` ("Units and concurrency" in
  [the connector contract](../../docs/connector-contract.md#units-and-concurrency)).

The JNI library opens `libconnector_api` with
`dlopen(path, RTLD_NOW | RTLD_LOCAL)` and never closes it. The dynamic linker
identifies a file by its device and inode, so if the DuckDB extension already
loaded the same file, `dlopen` returns that library and both share its state,
including initialization. `RTLD_LOCAL` keeps its symbols out of the global
namespace, since the JNI library looks up its one function in the handle, and
`RTLD_NOW` makes a missing dependency fail the load rather than a later call.
The C function table has no version of its own, so the JNI library checks
that `library_version` in the static information matches its own version.

## Data Sources and sessions

```java
String information = library.staticInformation(); // JSON: Connectors, their options, which are secret
try (DataSource dataSource =
        library.openDataSource("postgresql", options, Duration.ofSeconds(30));
    Session session = dataSource.openSession()) {
  // requests on the session
}
```

- `DataSource` and `Session` are `AutoCloseable`; `close()` closes once and
  later calls do nothing. A call after `close()` throws
  `IllegalStateException` in Java, without reaching the library.
- Following "Units and concurrency" in
  [the connector contract](../../docs/connector-contract.md#units-and-concurrency),
  a `DataSource` may be used from several threads at once, and a `Session`
  from one thread at a time. Each handle runs its calls under the shared side
  of a read-write lock and its close under the exclusive side, so `close()`
  from another thread waits for the running calls instead of freeing a handle
  in use.
- Close sessions before their Data Source. If the order is wrong, the
  library keeps it safe: the session still closes, and its calls throw
  `ConnectorException` of kind `INVALID_STATE`.
- Option values may be credentials. They appear in no `toString`, exception
  message or log of the binding: errors name the option, never its value.
  The binding passes values as UTF-8 bytes and erases its copies after the
  call; the caller's own `String`s cannot be erased.

Errors from the library are `ConnectorException`s with the contract's error
kind. Their message is safe to log; the Data Source's message is available
separately and stays out of `getMessage()` and `toString()`.

## Building and testing

```sh
nix develop --command gradle -p bindings/java build
```

The build compiles and tests with the Java 11 toolchain that the development
shell registers with Gradle. The tests build `libconnector_api` and
`libconnector_api_jni` into the repository's `target/java-binding`, put both
on the test classpath where the jar carries them, and open the connector
library both as a file and as a bundled resource. Each test class runs in a JVM of its own,
because loading and initialization are once per process.
