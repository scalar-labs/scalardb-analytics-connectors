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

## Metadata

```java
try (Cancellation cancellation = library.createCancellation()) {
  List<NamespaceEntry> namespaces =
      session.listNamespaces(NameFilter.all(), Duration.ofSeconds(30), cancellation);
  List<TableEntry> tables =
      session.listTables(NameFilter.of("public"), NameFilter.all(), Duration.ofSeconds(30));
  TableMetadataResult result =
      session.readTableMetadata(
          List.of(List.of("shop", "public", "orders")), Duration.ofSeconds(30), cancellation);
}
```

- Each request returns its whole result as Java objects; the JNI library
  converts the C result and frees it before returning. A failed request
  throws and returns nothing of what it read
  ([Requests and results](../../docs/connector-contract.md#requests-and-results)).
- Each request takes a positive timeout, counted from the call, and may take
  a `Cancellation`, which any thread cancels; the request then throws
  `ConnectorException` of kind `TIMEOUT` or `CANCELLATION`. A cancellation is
  never reset, and may serve requests on several sessions
  ([Cancellation and timeouts](../../docs/connector-contract.md#cancellation-and-timeouts)).
  Each request also has an overload without a timeout, such as
  `listNamespaces(NameFilter.all())` or
  `readTableMetadata(tables, cancellation)`, which sets no limit, as
  `openDataSource` can; such a request runs until it returns or its
  cancellation stops it.
- A request holds its session and cancellation open until it returns, so
  `close()` of either from another thread waits for it: cancel first. Making
  a close stop the running request is tracked in
  [#92](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/92).
  `Cancellation.cancel()` never waits for a close, and does nothing once the
  cancellation is closed.
- The results model what the C API reports: list entries that are items or
  unreadable ranges; table records that are complete, incomplete, "does not
  exist", "permission denied", or "not found"
  ([Missing information](../../docs/connector-contract.md#missing-information));
  columns whose type is mapped, unsupported, or unread; every Analytics type
  with its parameters; constraints; items reported as a value, missing, or
  not offered; and the source metadata JSON. Each case with its own data is a
  final subclass of an abstract class with a `Kind`.
- Reasons for missing or unreadable items, and the source metadata document,
  may carry Data Source text, so no `toString` prints them. Constraints'
  conditions and CHECK expressions are schema, like table and column names,
  and `toString` prints them.
- An output value outside the C header's constants, which the contract calls
  a newer contract, throws `ConnectorException` of kind `INTERNAL`, and so
  does an Analytics type nested deeper than 64 levels, which the conversion
  refuses rather than overflow the thread's stack. Neither the contract nor
  the type model bounds nesting yet; defining the bound there is tracked in
  [#95](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/95).

## Pushdown planning and reads

```java
PushdownResult result = session.planPushdown(offeredPlan); // a serialized Substrait Plan
if (result.kind() == PushdownResult.Kind.PLANNED) {
  PushdownResult.Planned planned = (PushdownResult.Planned) result;
  byte[] remotePlan = planned.remotePlan();
  Optional<byte[]> localPlan = planned.localPlan(); // absent for a complete pushdown
  try (RemoteExecution remoteExecution = planned.remoteExecution();
      ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) { // Arrow Java
    try (Operation operation =
            session.startRead(remoteExecution, Duration.ofMinutes(5), stream.memoryAddress());
        ArrowReader reader = Data.importArrayStream(allocator, stream)) {
      try {
        while (reader.loadNextBatch()) {
          // reader.getVectorSchemaRoot() holds the batch
        }
      } catch (IOException e) {
        ConnectorException error = operation.error().orElseThrow(); // the structured error
        // ...
      }
    } // closes the reader, which releases the stream, then the operation
  }
}
```

- `planPushdown` returns a `Planned` result, with the remote plan, the
  optional local plan, and the `RemoteExecution`, or an `Unsupported` one with
  its reason. The library's result is converted and freed before the call
  returns; only the `RemoteExecution` remains, and the caller closes it when
  the proposal is rejected or the state that holds it is dropped. Planning
  takes no timeout and cannot be cancelled. The connector contract describes
  a planning timeout that the library fixes, but the library does not enforce
  one yet, so for now planning has no time limit
  ([Functions](../../docs/connector-contract.md#functions)).
- A `RemoteExecution` is read on any session of a Data Source of the same
  Connector. To read it in another process, such as a Query Engine's worker,
  `encode()` it and `restoreRemoteExecution(bytes)` there on a session of a
  Data Source that process opened. The bytes contain no credentials and are
  valid only for the same library version. Use a `RemoteExecution` from one
  thread at a time: neither the contract nor the C header lets several
  threads use one at once yet
  ([#94](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/94)).
- `startRead` takes the address of a caller-allocated Arrow C stream
  interface `ArrowArrayStream` in the released state, so the binding depends
  on no Arrow Java version. When it returns, the structure holds the read's
  stream, which belongs to the caller and is released once by its consumer;
  with Arrow Java, `Data.importArrayStream` moves it into an `ArrowReader`,
  whose `close()` releases it. When it throws, it leaves nothing to release:
  the structure stays released. A structure that still holds a live stream is
  refused and left as it is, rather than overwritten.
- Arrow Java reads Decimal32 and Decimal64 values wrong. A batch carries an
  Analytics `Decimal(p, s)` in the narrowest Arrow decimal that holds it
  ([Analytics types](../../docs/analytics-types.md)): Decimal32 up to 9
  digits and Decimal64 up to 18, which the MySQL, PostgreSQL, Oracle, SQL
  Server, and Salesforce connectors return. Every Arrow Java release up to
  20.0.0, including 18.1.0 and 18.3.0, which Spark 4.0 and 4.1 ship, imports
  both into its 128-bit `DecimalVector` over the 4- or 8-byte values. The
  vector's accessors, and readers built on them such as Spark's
  `ArrowColumnVector`, read 16 bytes per value, so values come out wrong
  without an error, and can include bytes past the column's values; only
  nulls are right. Read such a column, at any depth, from its data buffer at
  its own width: value `i` is the unscaled `getDataBuffer().getInt(i * 4)`
  for Decimal32 or `getDataBuffer().getLong(i * 8)` for Decimal64, so
  `BigDecimal.valueOf(unscaled, scale)`, and `isNull(i)` still tells nulls.
  Tell the widths apart by the field's `ArrowType.Decimal.getBitWidth()`:
  the vector is a `DecimalVector` for 32, 64, and 128 bits. Decimal128 and
  Decimal256 read correctly. How decimals are carried in Arrow, including
  whether the library always sends Decimal128, is to be decided across the
  library, connectors, and adapters in
  [#96](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/96).
- The query is sent at the first pull, and the timeout counts from there
  until the stream ends. A scan whose time cannot be bounded can start
  without one, `startRead(remoteExecution, address)`, as `openDataSource`
  can, and is stopped by a cancel.
  `Operation.cancel()` stops the read from any thread, including a first pull
  waiting for the Data Source; a read cancelled before its first pull sends
  nothing. A pull that fails carries only the connector's message; the
  structured error is `Operation.error()`, until the operation is closed. A
  read is complete only when its stream ends without an error
  ([Cancellation and timeouts](../../docs/connector-contract.md#cancellation-and-timeouts),
  [Incomplete reads](../../docs/connector-contract.md#incomplete-reads)).
- A session runs one request at a time: while a read's stream has been
  neither pulled to its end nor released, planning or starting another read
  on that session throws `INVALID_STATE`, and the read keeps running. Plan on
  another session while a read is open.
- Release the stream, then close the operation, then the session. A stream
  still open when its operation, session, or Data Source is closed stays safe
  to pull and release, and its next pull fails with `INVALID_STATE`.
  `Operation.close()` cancels a running read first, so a pull blocked in
  another thread returns. Once the session is closed, though, the library
  refuses to cancel its operations, and such a pull ends only at its timeout,
  or, for a read without one, when the Data Source returns. Making a close
  stop the read is tracked in
  [#92](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/92).
- The plans hold the request's literals and an unsupported reason may hold
  Data Source text, so `toString` prints neither. Giving the reason the rules
  of an error message, so that it can be printed, is tracked in
  [#93](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/93).

Errors from the library are `ConnectorException`s with the contract's error
kind. Their message is safe to log; the Data Source's message is available
separately and stays out of `getMessage()` and `toString()`.

## Building and testing

Run from the repository root, whose `settings.gradle.kts` includes the
binding as the project `:scalardb-analytics-connector`:

```sh
nix develop --command gradle :scalardb-analytics-connector:build
```

The build has no Gradle wrapper: Gradle comes from the development shell,
whose flake sets the version of every tool. The build compiles and tests with the Java 11 toolchain that the development
shell registers with Gradle. The tests build `libconnector_api` and
`libconnector_api_jni` into the repository's `target/test-library`:
`libconnector_api` is the test library, built by `cargo build-test-library`
(`.cargo/config.toml`), which the DuckDB adapter's tests share. They put both
on the test classpath where the jar carries them, and open the connector
library both as a file and as a bundled resource. They also build a connector
library that returns malformed metadata results, pushdown results, and reads
(`crates/connector-api-jni/examples/misbehaving_connector_api.rs`), to check
that the JNI library rejects each one and frees it. Each test class runs in a JVM of its own,
because loading and initialization are once per process. The tests consume
read streams through Arrow Java's C Data interface and build offered plans
with Substrait's Java protobuf classes; both are test dependencies only. A
test reads Decimal32 and Decimal64 columns, and fails once an Arrow Java
version reads them correctly through `DecimalVector`.
