# Spark adapter

The Query Engine Adapter for Apache Spark, in Java, on top of the
[Java binding](../../bindings/java). One jar is built per Spark release line,
4.0 and 4.1, for Java 17, the oldest Java that Spark 4 runs on. Spark 4 is
published for Scala 2.13 only, and the adapter's public API has no Scala types.

The module loads and initializes the connector library in a Spark driver or
executor, provides a read-only catalog of a Data Source's namespaces, tables,
and schemas, and reads tables: a read with filters and projection on one table
is one request to the Connector, planned on the driver and read on an executor
through the Arrow C Data Interface, with the part the Connector leaves to a
local plan run by the adapter over the remote rows.

## Library initialization

The adapter owns the connector library in a Spark driver or executor
([Units and concurrency](../../docs/connector-contract.md#units-and-concurrency)).
The first call of `SparkConnectorLibrary.get()` in a JVM opens the library and
initializes it, and later calls return the same `ConnectorLibrary`. The driver
and each executor initialize their own JVM's library on their first use, so
nothing has to run when the application starts.

- When the library is already initialized, the adapter uses it as it is and
  does not use its own settings. This happens when an application that embeds
  Spark owns the library, or when the DuckDB extension in the same process
  initialized it first. This follows
  [Units an adapter holds](../../docs/adapter-implementation.md#units-an-adapter-holds).
- The adapter never shuts the library down, because Spark never unloads it.
  This is the same as the DuckDB extension.
- A call that fails leaves nothing behind, and the next call tries again.

### Configuration

The library's settings apply to the whole process, so they are application
settings rather than catalog options. The adapter reads them from the
application's `SparkConf` (for example `--conf` or `spark-defaults.conf`), which
the driver and every executor share:

| Key | Value | When unset |
| --- | --- | --- |
| `spark.scalardb.analytics.connectors.adbcDriverDirectory` | The directory from which ADBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`, as for the [DuckDB extension](../duckdb/README.md#entry-points); otherwise none |
| `spark.scalardb.analytics.connectors.odbcDriverDirectory` | The directory from which ODBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY`; otherwise none |
| `spark.scalardb.analytics.connectors.libraryFile` | An existing `libconnector_api` to open instead of the jar's, such as the distribution package's `lib/libconnector_api.so` | The jar's library |

- An environment variable is read in each JVM, so on a cluster it must be set
  for the executors too, for example with `spark.executorEnv.<name>`. The keys
  reach every executor with the configuration.
- An empty value counts as unset.
- A relative path is resolved against the JVM's working directory. On YARN or
  Kubernetes, drivers shipped with `spark.archives` can be named by the
  directory they are unpacked to, which is the same on every executor.
- The settings are read once per JVM. A later `SparkContext` in the same JVM
  uses the library as the first one initialized it.
- The keys are not read from the session's SQL configuration. A SQL user can
  change that configuration with `SET`, and the directories name native code
  that the process loads. A key under `spark.sql.catalog.<name>` would also give
  two catalogs a setting that the process has only once.
- Set `libraryFile` when the process also loads the DuckDB extension. Use the
  file the extension links, so that the process holds one library instance. Also
  set it when an embedding application opened the library with
  `ConnectorLibrary.load`, because the binding opens one library file per JVM.

The log names the library file and the driver directories at INFO. Error
messages name the key or environment variable, but not the path, because they
may reach a SQL user.

### Class loaders

The binding loads its JNI library from one class loader per JVM. Put the jar on
Spark's classpath at startup, with `--jars`, `spark.jars`, or
`spark.{driver,executor}.extraClassPath`. Don't add it per session, for example
with `ADD JAR` in a REPL or as a Spark Connect artifact. With a second class
loader, the library fails to load and the message says why.

## Catalog

`SparkConnectorCatalog` is a Spark catalog (`TableCatalog` and
`SupportsNamespaces`) of one Data Source. It lists the Data Source's
namespaces and tables and gives each table the schema of its table metadata.
It is read-only.

```properties
spark.sql.catalog.pg                   = com.scalar.db.analytics.connector.spark.SparkConnectorCatalog
spark.sql.catalog.pg.connector         = postgresql
spark.sql.catalog.pg.option.host       = 127.0.0.1
spark.sql.catalog.pg.option.port       = 5432
spark.sql.catalog.pg.option.database   = shop
spark.sql.catalog.pg.option.user       = analyst
spark.sql.catalog.pg.option.password   = ...
```

```sql
SHOW NAMESPACES IN pg;
SHOW TABLES IN pg.public;
DESCRIBE TABLE pg.public.orders;
```

### Catalog options

Spark passes the keys under `spark.sql.catalog.<name>.` to the catalog when it
first uses it:

| Key | Value | When unset |
| --- | --- | --- |
| `connector` | The Connector's name, as the library's static information lists it | Required |
| `option.<name>` | The connection option `<name>`, passed to the Connector as it is | The Connector's default, if it has one |
| `connectionTimeout` | The limit on connecting while the Data Source and its sessions open, which cannot be cancelled | `30s` |
| `metadataTimeout` | The limit on each namespace list, table list, and table metadata request | `60s` |
| `readTimeout` | The limit on each read, from its first pull until its stream ends ([Reads](#reads)) | `24h` |

- The catalog's own keys match in any case. An option's name is passed as
  spelled, since the Connector names its options.
- A timeout is a positive Spark time string, such as `30s`, `500ms`, or `5min`;
  a number alone is milliseconds. A request over its limit fails with the
  `timeout` kind.
- Any other key fails the catalog, so that a misspelled key is not ignored.
  Error messages name the key, never its value.
- The connector library's process settings are not catalog options
  ([Configuration](#configuration)).

### Credentials

Connection option values may be credentials. The catalog writes none to an
error message, log line, `toString`, table property, or plan, and the binding
erases the copies it passes to the library.

Reads send the options from the driver to the executors, which open the Data
Source with them ([Reads](#reads)): the Spark configuration of an executor may
not hold them, as when an application takes them from the Physical Catalog.
They travel inside each task, which Spark serializes and may keep in its
block manager on local disk. Enable Spark's RPC encryption so that they never
cross the network in clear, and encryption of local disk I/O for the blocks:

```properties
spark.authenticate             = true
spark.network.crypto.enabled   = true
spark.io.encryption.enabled    = true
```

Without these, anyone who can read the network between the driver and the
executors, or the executors' local directories, can read the credentials. Spark itself shows its
configuration in the Environment tab of its UI, in event logs, and in the
output of `SET`, with the values redacted whose keys match
`spark.redaction.regex`. Its default on Spark 4.0 and 4.1,
`(?i)secret|password|token|access[.]?key|credential`, matches options such as
`option.password` and `option.secret_access_key`, but not every secret: the
Salesforce Connector's `private_key` is one it misses. The library's static
information says which options are secret, and the catalog logs a warning
naming the key of each secret option set that `spark.redaction.regex` does
not match. Extend the regex when the application starts, such as with
`|private_key`; the Spark configuration cannot change it later.

A SQL user can define a catalog with `SET spark.sql.catalog.<name>...` and
open a Data Source from the driver with any options, as with any Spark
catalog. This cannot make the process load native code, because the driver
directories are not catalog options.

### Namespaces and tables

- A namespace is the Data Source's name path as it is. The PostgreSQL
  Connector's namespaces are the schemas of the database it connects to, so
  in `pg.public.orders` the namespace is `public` and the table `orders`; with
  a Connector whose namespaces have two names, such as `[test, public]`, the
  table is `cat.test.public.orders`. Spark's namespaces nest, so the root lists
  the first names (`test`), and each namespace lists the namespaces directly
  inside it (`test.public`).
- Names are matched exactly as the Data Source spells them, as the connector
  contract's name filters do, with no case folding.
- A range of namespaces or tables that the Connector could not read is not
  listed. Asking for a namespace or its tables inside such a range fails
  with `SparkConnectorException`, rather than reporting the namespace missing,
  because the range may hold it.
- A table's schema holds the columns that have a Spark type, in the Data
  Source's order, with their nullability. A column without one is left out,
  because it never reaches a read: an unsupported column, a column whose type
  could not be read, or an Analytics type with no Spark type
  ([Type mapping](#type-mapping)). Naming it fails as an unknown column.

Each table has these properties, which `SHOW TBLPROPERTIES` and
`DESCRIBE TABLE EXTENDED` show:

| Property | Value |
| --- | --- |
| `scalardb.analytics.table_kind` | `TABLE`, `VIEW`, `EXTERNAL`, or the source's own term for another kind |
| `scalardb.analytics.complete` | `false` when the table metadata is incomplete: an item could not be read, or the source may hide columns the credential may not read |
| `scalardb.analytics.omitted_columns` | The columns left out of the schema, each with why; absent when none is |

The state of a table's metadata decides what Spark gets
([Missing information](../../docs/connector-contract.md#missing-information)):

| Table metadata | Spark |
| --- | --- |
| Complete or incomplete | The table, with the columns that were read |
| Does not exist | `NoSuchTableException`, so the table is missing |
| Permission denied | `SparkConnectorException`: the table exists |
| Not found | `SparkConnectorException`: the Data Source omits tables the credential may not read, so the table may exist |

Only "does not exist" makes a table missing, so `tableExists` answers false
only for it and fails for the other two, as the DuckDB adapter does. The
reasons the Connector gives for those states may carry Data Source text, so
messages leave them out.

A table supports batch reads only ([Reads](#reads)). Writes and DDL fail: the
catalog throws `UnsupportedOperationException` for creating, altering,
dropping, purging, or renaming tables and for creating, altering, or dropping
namespaces, and Spark refuses writes and streaming reads of a table that can
only be read in batches.

### Errors

A request that fails throws `SparkConnectorException`, an unchecked exception
whose message says what the catalog was doing and the error's kind as the
contract names it, as the DuckDB adapter's messages do:

```text
ScalarDB Analytics could not read the table metadata of public.orders in catalog pg: connection: ... (Data Source code 08006)
```

Its cause is the binding's `ConnectorException`, with the kind, whether the
request may be retried, and the Data Source's own code and message. That
message may contain user data, so it stays out of the exception's message.
Spark's own exception types do not fit: `AnalysisException` is checked, and
the catalog methods declare only its `NoSuch*` subclasses.

### Lifecycle

- Spark initializes a catalog on its first use in a session. The catalog then
  initializes the connector library if no one has
  ([Library initialization](#library-initialization)) and opens the Data
  Source. When that fails, Spark keeps no catalog, and its next use tries
  again with the options then set.
- The catalog runs each request on a session of its own, taken from a pool or
  opened, so requests from several threads run at once and each session is
  used by one thread at a time
  ([Units and concurrency](../../docs/connector-contract.md#units-and-concurrency)).
  A session whose request failed is closed rather than reused. The pool holds
  as many sessions as requests ran at once.
- Nothing is cached: each `loadTable` reads the table's metadata again, so a
  query sees the source's current schema. A list that comes back empty takes
  a second request, to tell an empty namespace from a missing one.
- Spark never closes a catalog, so the catalog closes its sessions and Data
  Source when the Spark application ends. Each `SparkSession` has catalogs of
  its own, and so Data Sources of its own, which also close only then.
- Spark gives a catalog call no way to be cancelled, so cancelling a query
  does not stop a request already sent to the Data Source; it ends when the
  source answers or its timeout passes.

## Reads

A query reads a table of the catalog as any Spark table:

```sql
SELECT id, amount FROM pg.public.orders WHERE amount > 100 AND status = 'open';
```

### Planning on the driver

Spark pushes the query's filters on the table and the columns it needs into
the scan (`SupportsPushDownV2Filters`, `SupportsPushDownRequiredColumns`). The
adapter builds one offered plan of the scan, `RelRoot → ProjectRel → FilterRel
→ ReadRel` over the table's base schema, with the table's names copied from its
table metadata
([Building offered plans](../../docs/adapter-implementation.md#building-offered-plans)),
and plans it on a session of the catalog's pool when Spark first needs the
scan's partitions or its description, once per scan. Spark also builds scans
it never reads, such as for `DESCRIBE TABLE EXTENDED`, which asks a scan for
statistics; those are not planned.

- **Filters.** Each filter Spark pushes is translated whole or not at all, and
  every filter is also returned to Spark, which applies it again after the
  scan. A filter is translated when Substrait's comparison functions express
  its meaning:

  | Spark predicate | Offered as |
  | --- | --- |
  | `=`, `<>`, `<`, `<=`, `>`, `>=` | `equal`, `not_equal`, `lt`, `lte`, `gt`, `gte` of a column and a literal of the column's Spark type, or of two columns of one Analytics type, where the type offers the comparison ([Type mapping](#type-mapping)) |
  | `<=>` | `is_null` for a null literal; `is_not_null` and `equal` for another literal, so that the condition is never null |
  | `IN` | `or` of `equal`; not offered with a null among the values |
  | `IS NULL`, `IS NOT NULL` | `is_null`, `is_not_null`, of a column of any type |
  | `AND`, `OR`, `NOT` | `and`, `or`, `not`, when every part is offered |

  Not offered, and so applied by Spark only: comparisons with a null literal,
  casts, functions, `LIKE` and other string predicates, fields inside a
  struct, and literals a type does not hold, such as a negative number for an
  unsigned column. A column Spark compares with a literal of another type is
  compared through a cast, which is not offered.

  Long `IN` lists and many filters are offered as balanced trees of `or` and
  `and`, because the library decodes an offered plan with protobuf's nesting
  limit. A filter whose calls nest more than 16 deep, such as an `IN` list of
  more than 32,768 values, and the filters after the first 256 offered stay
  in Spark.
- **Columns.** The plan outputs the columns Spark needs, each with its whole
  type; a query that needs none, such as `count(*)`, reads one column.
- **Planned results.** The adapter adopts a planned result it can install:
  a complete pushdown, or a partial one whose local plan it can run
  ([Applying a planned result](../../docs/adapter-implementation.md#applying-a-planned-result)).
  The local plan, `Project? -> Filter? -> RemoteResult`, runs in the reader
  on each executor, over the remote output's Arrow batches: the filter
  selects rows and the projection makes the scan's columns of the remote
  ones, without copying the values it passes through. This includes the
  fully local fallback, where the Connector reads the table remotely and
  leaves the whole filter and projection local: the table is read once, by
  the adopted remote execution.

  The adapter runs these local expressions, with their Substrait meaning
  over Analytics types
  ([Comparison](../../docs/analytics-types.md#comparison)):

  | Substrait | In the reader |
  | --- | --- |
  | column reference | a top-level column of the remote output that has a Spark type |
  | literal | a value of the type of the operand it is compared with, or of its output column |
  | `equal`, `not_equal`, `lt`, `lte`, `gt`, `gte` | for the comparisons the adapter offers for the type (above); null when an operand is null |
  | `is_null`, `is_not_null` | of any column; never null |
  | `and`, `or`, `not` | three-valued: `false AND null` is false, `true OR null` is true, `NOT null` is null |

  Each comparison compares as its Analytics type defines, over the Spark
  values: -0 equals +0 and NaN equals NaN after every other number, text by
  UTF-8 bytes (code points), binary by unsigned bytes, Time by its
  fixed-width text, unsigned integers in their wider Spark type.

  A result whose local plan has anything else (another function, a cast, a
  comparison of two literals, a comparison of a type the adapter does not
  compare, a literal that is not a value of its type, a column Spark has no
  type for, an emit on its filter or remote result), or whose remote plan is
  not a read with direct column references (or has an emit outside its
  projection), is rejected: its remote execution is closed and nothing of it
  is kept. The adapter then offers the next request:
  1. the needed columns of the rows that satisfy every translated filter;
  2. the needed columns of every row, if there are filters.

  Every filter is applied by Spark too, so either read gives the query's
  rows. If neither is adopted, the query fails with
  `SparkConnectorException` ("could not plan a read"). A result that breaks
  the contract (a local plan over something other than the remote result,
  output columns other than the requested ones) fails the query rather than
  being rejected. A planning error, such as `connection`, fails the query
  with its kind. Planning requests have no time limit.
- The scan's description, which Spark shows in `EXPLAIN` and its UI, names the
  filters of the adopted request, the columns its remote plan reads, and the
  operators of its local plan, outermost first:

  ```text
  ScalarDBAnalyticsScan pg.public.orders PushedPredicates: [amount > 100, status = 'open'], ReadColumns: [id, amount, status], LocalPlan: []
  ```

  `LocalPlan: [Project, Filter]` is a fully local fallback. Spark asks the
  scan builder which predicates it pushed before the scan is planned, so
  Spark's own log lists those the adapter offered.

### Reading on executors

- A read is one Spark partition: the Connector runs one query and returns one
  stream. Queries that read several tables read them in parallel.
- The driver encodes the adopted remote execution, which holds no credentials,
  into the partition, and the catalog's Connector, connection options, and
  timeouts into the reader factory
  ([Execution in another process](../../docs/adapter-implementation.md#execution-in-another-process)).
  The remote execution is valid only for the library version that planned it,
  so the driver and the executors load the same adapter jar.
  The task initializes the executor's library if no one has
  ([Library initialization](#library-initialization)), opens the Data Source
  and a session, restores the remote execution, and starts the read. It closes
  all of them when the task ends, however it ends. The executor never plans
  again.
- The query is sent at the task's first pull, and `readTimeout` counts from
  there until the stream ends. A read over its limit fails with the `timeout`
  kind.
- When Spark kills a task, as when a job is cancelled, the adapter cancels its
  read, also while a pull waits for the Data Source: Spark's interrupt does
  not reach a call waiting in native code, so the adapter checks every 100 ms
  whether Spark killed a reading task.
- A failed read fails the task with `SparkConnectorException`, whose message
  has the error's kind and the Data Source code, as the catalog's errors do:

  ```text
  ScalarDB Analytics could not read pg.public.orders in catalog pg: connection: ... (Data Source code 08006)
  ```

  Rows the read returned before the error are part of an incomplete result,
  which Spark discards with the task.
- Batches arrive through the Arrow C Data Interface as Spark `ColumnarBatch`es,
  with no copy where Spark reads the Arrow type as the mapped type. Before the
  first pull, each stream column's name, Arrow type, nullability, extension
  name, and struct field names are checked against the planned type; a
  difference fails the read as a Connector defect
  ([Unexpected types](../../docs/analytics-types.md#unexpected-types)).
- Arrow Java up to 18.3, Spark 4.1's, imports a Decimal32 or Decimal64 column,
  the encoding of decimals of up to 18 digits, into its 128-bit decimal
  vector, whose accessors then read the wrong bytes. The adapter reads such
  columns' data at their real width instead.

## Type mapping

Each Analytics type maps to one Spark type
([Execution](../../docs/analytics-types.md#execution)). The mapping is the
same on Spark 4.0 and 4.1, since both lines are built from the same sources.

| Analytics type | Spark type | Loss | Offered comparisons |
| --- | --- | --- | --- |
| Boolean | BooleanType | Lossless | Equality, order |
| Byte, SmallInt, Int, BigInt | ByteType, ShortType, IntegerType, LongType | Lossless | Equality, order |
| UnsignedByte, UnsignedSmallInt, UnsignedInt | ShortType, IntegerType, LongType | Spark has no unsigned integers; the next wider signed type holds every value, and the type no longer says that values are never negative | Equality, order, with a literal in the unsigned range |
| UnsignedBigInt | DecimalType(20, 0) | Spark's widest integer is signed 64-bit; a 20-digit decimal holds every value, and the value is no longer an integer type | Equality, order, with a literal in the unsigned range |
| Float, Double | FloatType, DoubleType | Lossless | Equality, order; Spark compares as the type does (NaN equals NaN and is largest, −0 equals 0) |
| Decimal(p, s), p ≤ 38, s ≥ 0 | DecimalType(p, s) | Lossless | Equality, order |
| Decimal(p, s), s < 0, p − s ≤ 38 | DecimalType(p − s, 0) | Spark refuses a negative scale by default; a scale of 0 with −s more digits holds every value, as Decimal(10, −2) in DecimalType(12, 0), and the declared precision is lost | None |
| Decimal(p, s), p > 38 or p − s > 38 | None | Spark decimals hold at most 38 digits; the column is left out of the schema | — |
| Text | StringType | Lossless | Equality, order; Spark's default collation, UTF8_BINARY, compares by bytes as the type does |
| Blob | BinaryType | Lossless | Equality, order |
| Date | DateType | Lossless | Equality, order |
| Time | StringType | Spark 4.0 has no time-of-day type; the value is the text `HH:mm:ss.SSSSSS`, whose fixed width keeps the order and equality of the times | Equality, order, with a literal in the form `HH:mm:ss.SSSSSS`; another text, such as `10:20:30`, compares differently as text and is not offered |
| Timestamp | TimestampNTZType | Lossless | Equality, order |
| TimestampTz | TimestampType | Lossless; Spark shows the instant in the session time zone | Equality, order |
| Duration | DayTimeIntervalType(DAY, SECOND) | Lossless: microseconds, as Spark reads an Arrow duration | Equality, order |
| Interval | CalendarIntervalType | Nanoseconds are truncated to microseconds | None; Spark does not compare intervals |
| Array(T) | ArrayType of T's type, with the element nullability | As T | None |
| Map(K, V) | MapType of K's and V's types, with the value nullability | As K and V | None |
| Struct(...) | StructType of the fields' types, with their names and nullability | As each field | None |
| Uuid | StringType | The type's meaning is lost, and values are handled as strings | Equality, with a literal in the canonical lowercase form |
| Json | StringType | The JSON type is lost; the text is kept | Equality, of the text |
| Enum | StringType | The member set and order are lost | Equality, with a member's label; the type defines no order |
| Year | ShortType | The meaning of a year is lost | Equality; the type defines no order |
| TimeWithTimeZone | StringType | The time-of-day meaning is lost; the text is kept | None; text equality differs from the type's for text in another form |

A nested type whose part has no Spark type, such as an Array of
Decimal(50, 2), has none either. Reads convert the values that do not arrive in
the Arrow form Spark reads for the mapped type: unsigned integers, decimals with
a negative scale, Decimal32 and Decimal64, and Time, also inside arrays, maps,
and structs.

"Offered comparisons" are the comparisons the adapter offers to the Connector
([Comparison](../../docs/analytics-types.md#comparison)): only where Spark
compares the mapped type as the Analytics type defines its comparison, so that
a condition means the same remotely and in Spark. A column of any type can be
tested with `IS NULL` and `IS NOT NULL`.

## Native libraries

The jar carries the adapter's classes, the binding's classes, and:

- protobuf-java and the Substrait classes the adapter generates from the
  specification version the library pins (v0.69.0), relocated under
  `com.scalar.db.analytics.connector.spark.shaded`: Spark brings an older
  protobuf, and other plugins their own Substrait classes;
- Arrow's `arrow-c-data` of the line's Arrow version (18.1.0 for Spark 4.0,
  18.3.0 for 4.1), not relocated, since its JNI library is bound to its class
  names and it imports into Spark's own Arrow vectors. Its license and notice
  are under `META-INF/third-party/arrow-c-data/`. Spark provides the rest of
  Arrow.

The development jar of the build carries no native library. The release jar
of each line, which the distribution package ships in `spark/`, also carries
both native libraries of each platform, `linux_amd64`, `linux_arm64`, and
`osx_arm64`, as the binding's resources
`com/scalar/db/analytics/connector/native/<platform>/<file>`
([Release jars](#release-jars)):

- `libconnector_api_jni`, which the binding always extracts from the jar;
- `libconnector_api`, which the binding extracts unless `libraryFile` names
  another file. It has the package's connectors except those that link a
  library of the package's `lib/`, because the binding extracts each library
  to a directory of its own, where it finds nothing beside it: on Linux, it
  has no SQL Server through ODBC connector, which links unixODBC. To use that
  connector, set `libraryFile` to the package's `lib/libconnector_api.so`, and
  `odbcDriverDirectory` to its `odbc-drivers`. On macOS it is the package's
  `lib/libconnector_api.dylib`.

The license texts of the Rust crates built into each platform's libraries are
under `META-INF/third-party/native/<platform>/`, with those of protobuf and
Substrait under `META-INF/third-party/`.

## Building and testing

```sh
nix develop --command gradle :scalardb-analytics-connectors-spark:build
```

- Run from the repository root: the adapter is the project
  `:scalardb-analytics-connectors-spark` of the root Gradle build
  (`settings.gradle.kts`), which has no wrapper, and depends on the binding's
  project, `:scalardb-analytics-connector` (`bindings/java`).
- It generates the Substrait Java classes with protoc from Maven Central, from
  the protobuf definitions that `SUBSTRAIT_PROTO_DIR` names; the development
  shell sets it, as for the DuckDB adapter.
- The build compiles the same sources once per Spark line, against
  `spark-sql_2.13` of that line, which is `compileOnly` because a cluster
  provides Spark, Scala, and SLF4J.
- Each line gets a jar, `build/libs/scalardb-analytics-connectors-spark-<line>_2.13.jar`,
  and a test task, `testSpark40` or `testSpark41`. The jar carries no native
  library; the tests put the host's on the classpath.
- The development shell registers the Java 17 toolchain with Gradle.

### Release jars

`releaseJars` builds each line's release jar,
`build/release/scalardb-analytics-connectors-spark-<line>_2.13-<version>.jar`,
with the repository's version (`[workspace.package]` in `Cargo.toml`) in its
name and manifest. It is the line's jar with the native libraries of every
platform, which the distribution package's build makes on each platform
([Packaging](../../packaging/README.md#spark-adapter-jars)), and their license
texts. The project property `nativeLibraries` names their directory, one
subdirectory per platform as the binding names it:

```text
<nativeLibraries>/linux-x86_64/   libconnector_api.so, libconnector_api_jni.so,
<nativeLibraries>/linux-aarch64/  rust-crates.txt, rust-crates-jni.txt
<nativeLibraries>/osx-aarch64/    libconnector_api.dylib, libconnector_api_jni.dylib,
                                  rust-crates.txt, rust-crates-jni.txt
```

- The task fails unless the directory holds exactly these files, each library
  a shared library of its platform's format and architecture, read from its
  header. It never takes a library from the tests' `target/test-library`.
- It also needs `SUBSTRAIT_PROTO_DIR` and `PROTOBUF_LICENSE_FILE`, which the
  development shell and its `spark-package` shell set, for the license texts
  of Substrait and protobuf. protobuf-java must be of the release of the
  prebuilt protobuf that `packaging/dependencies.json` declares.
- Entries are sorted and carry no timestamps, so the same inputs make the
  same jar.
- `build` and the tests never build a release jar, so they need only the
  host's test libraries.

`packaging/spark-jars.sh` runs it for the distribution package.

The tests run Spark in local mode inside the test JVM, with the JVM options
that Spark's launcher passes on Java 17. They need no Docker. They compile and
run against the line's jar, as a cluster would load it, beside Spark's own
protobuf and Arrow, and use the relocated Substrait classes by their relocated
names.

- **Native libraries:** the tests use the libraries the binding's build makes
  for its own tests: the test library `libconnector_api`, with the SDK's test
  Connector and the PostgreSQL Connector, built by `cargo build-test-library`,
  and `libconnector_api_jni`, both in the repository's `target/test-library`.
- **Library initialization:**
  - reading the configuration (keys, environment fallback, empty values,
    relative paths, invalid paths not echoed);
  - initialization on the driver and in tasks, including concurrent first calls;
  - a library that the application already initialized;
  - a configured library file;
  - a `SET` in the session that does not change the settings;
  - failures that are not cached.
- **Catalog**, against the test Connector's catalog (`TestCatalog` in
  `crates/connector-sdk/src/test_connector.rs`), through the catalog's methods
  and through Spark SQL:
  - the catalog options, their errors, and their `toString`;
  - nested namespaces, tables per namespace, missing and unreadable namespaces;
  - the schema of a column of every Analytics type kind, nullability, and the
    columns left out; the type mapping of parameters the fixtures lack, such
    as wide and negative-scale decimals and nested types, built through the
    binding's package (`MetadataValues`);
  - each table metadata state, and `tableExists`;
  - errors of the `data source`, `timeout`, `internal`, and `invalid settings`
    kinds with their messages, and every kind's name;
  - DDL and writes refused;
  - the token option in no message, stack trace, `toString`, property, Spark
    output, or captured log line, and the warning for a secret option that
    `spark.redaction.regex` does not match;
  - requests on 8 threads at once while another blocks until its timeout;
  - the Data Source closed when the application ends, and a failed
    initialization tried again.
- **Reads**, through the catalog and through a test catalog of the test
  Connector's read behaviors (`BehaviorCatalog`), whose names would fail its
  table metadata requests:
  - every Analytics type's value and null through a read of the `values`
    table, as Spark types;
  - the translation of each predicate form, each offered type, and each
    refusal: every offered plan is planned, which validates it, and the
    condition the test Connector returns in its local plan is compared with
    the offered one;
  - local plans: the test Connector plans only reads of the whole table, so
    every query with a filter or projection runs a local projection, or the
    fully local fallback, over one read; the reader's own rows are checked,
    before Spark filters again, for each offered filter form of each type
    with the row of nulls, and over many batches; the `unlowerable` table's
    result is rejected and the request without filters adopted; a complete
    result, which the test Connector gives only for a bare read, is read
    through the reader;
  - results with remote work, from the test Connector's `remote_values`
    table, which it plans as a SQL Connector plans: a complete pushdown of a
    filter and a projection, read as its stream; a local filter over remote
    columns in another order than the base schema's, including a column only
    the local plan uses; an unsupported request followed by the request
    without filters; a planning error that leaves the scan unplanned;
  - a `pushPredicates` call that fails after accepting a predicate, which
    leaves the builder's filters as they were (checked by the rows the scan
    reads);
  - the partition and reader factory, serialized as Spark sends them to
    executors, read after the driver's catalog has closed;
  - the lowering of hand-built remote and local plans that the test
    Connector cannot produce: remote projections whose positions differ from
    the base schema's, renamed columns, local projections with expressions,
    functions declared under other anchors, every rejection and every
    contract break; and the evaluation of each comparison (NaN, -0, code
    points, unsigned bytes) and of three-valued logic;
  - conversions the test Connector's values do not reach: extremes and
    negative values of unsigned integers, Decimal32, Decimal64, and negative
    scales, several rows, and conversions inside arrays, maps, and structs;
  - empty results, 1,000 batches, a batch of 100,000 rows, `LIMIT`, and reads
    on several threads at once;
  - errors before and after rows, in planning, and of unknown tables; a read
    over its timeout; a cancelled job whose task waits in a pull;
  - every allocator and stream released after each test;
  - the token in no `EXPLAIN` mode, plan description of Spark's SQL UI,
    `toString` of the scan, factory, or partition, message, or log line.
- **One JVM per test class**, because loading and initialization are once per
  process. The Gradle task sets both environment variables for the tests.

Against the items of [Integration tests](../../docs/adapter-implementation.md#integration-tests):

| Item | Coverage |
| --- | --- |
| Complete pushdown; read, projection, and filter offered as one region | `remote_values` cases: one request, run whole by the Connector, adopted without a local plan, its stream read as it is; and the end-to-end test |
| Partial pushdown; Connector-introduced intermediate columns | `remote_values` cases with a filter left local over remote columns in their own order, and the test Connector's local projections and fully local fallback; the end-to-end test |
| Unlowerable local plan, then another request adopted; unsupported results and errors | The test Connector's `unlowerable` table and `remote_values`' unsupported filter, each with Spark's read schema and filter as built; planning errors, which leave the scan unplanned |
| Fully local fallback | Test Connector cases: one request, one partition, the reader returning only the rows its filter keeps |
| Execution of the adopted remote execution | The reader reads the planned stream columns without planning again; one batch larger than Spark's batch size, a value of every Analytics type |
| Native handle persistence | The partition and factory, serialized, read after the driver's catalog closed; in the end-to-end test, an executor in a JVM of its own |
| The Spark rollback case | A failing `pushPredicates` call, from the initial state and after an earlier call |
| Connector-introduced expressions | Hand-built local plans only: no Connector produces a local expression beyond the offered filter and column selections yet |
| The first scan initializes the exact base `ReadRel` before later attempts | Not applicable: a scan makes its attempts in one call, each from the binding and base schema of the table's metadata |
| Alternative join shapes | Out of scope: the adapter offers no join regions |

The end-to-end test, [`test/e2e.sh`](test/e2e.sh), runs `spark-sql` of the
open-source Spark distribution of a line against the test Connector, as a user
would: complete and partial pushdown with their plans, the fully local
fallback, an unsupported request, values of several types, an aggregate, a
join with a Spark table, the table list, a rejected write and DDL, the token
redacted in `SET` and in no output or log, and a run whose executor is a JVM of
its own, which initializes its own library. It needs neither a server nor
Docker. It runs either jar:

- the development jar, with the libraries the binding's build made for its
  tests, packed into a jar beside it, as CI runs it after the build:

  ```sh
  nix develop --command gradle :scalardb-analytics-connectors-spark:build
  nix develop --command sh -c 'adapters/spark/test/e2e.sh \
    "$(adapters/spark/test/spark-distribution.sh 4.1 target/spark-distributions)" \
    adapters/spark/build/libs/scalardb-analytics-connectors-spark-4.1_2.13.jar \
    bindings/java/build/bundled-libraries'
  ```

- the release jar as the package ships it, alone on the classpath, with its
  own JNI library and the test library as `libraryFile`, since the jar's
  library has no test Connector:

  ```sh
  nix develop --command sh -c 'cargo build-test-library && adapters/spark/test/e2e.sh \
    "$(adapters/spark/test/spark-distribution.sh 4.1 target/spark-distributions)" \
    <package>/spark/scalardb-analytics-connectors-spark-4.1_2.13-<version>.jar \
    target/test-library/debug/libconnector_api.dylib'
  ```

[`test/spark-distribution.sh`](test/spark-distribution.sh) downloads the
distribution of the line's release in `build.gradle.kts` from the Apache
archive, about 0.55 GB, and checks it against the checksum it pins.

To add a Spark release line, add it to `sparkLines` in `build.gradle.kts`, and
its distribution's checksum to `test/spark-distribution.sh`. CI builds, tests,
and runs the end-to-end test of every line in that map.
