# Using with Spark

The Spark adapter is a jar that adds Data Sources to Apache Spark as
catalogs. Each catalog is one read-only Data Source, such as one PostgreSQL
database or one Salesforce org, with its namespaces and tables. You query its
tables with ordinary Spark SQL or DataFrames, and Spark runs filters and
projections at the source when the connector can run them there
([Pushdown](#pushdown)).

::: warning Access goes directly to the source
The adapter reads directly from the source with the credentials you give it,
not through ScalarDB Analytics' catalog and access control. Only the source's
own privileges for those credentials decide what a query can read.

Through [ScalarDB Analytics](./glossary.md#scalardb-analytics), an engine
would instead plan with the table metadata stored in its
[Physical Catalog](./glossary.md#physical-catalog) when a Data Source was
registered, and ScalarDB Analytics' authentication and authorization would
decide what a user sees.
:::

::: warning Only Spark 4.0 and 4.1, on Java 17 or later
One jar is built for each Spark release line, 4.0 and 4.1, against Spark 4.0.5
and 4.1.4. Spark 4 is published for Scala 2.13 only, so each jar is for Scala
2.13. The jars target Java 17, the oldest Java that Spark 4 runs on.
:::

## Getting the jar

The [distribution package](./getting-started.md#install-the-package)
carries the jar of each Spark line in `spark/`:

| Spark line | Jar |
| --- | --- |
| 4.0 | `spark/scalardb-analytics-connectors-spark-4.0_2.13-<version>.jar` |
| 4.1 | `spark/scalardb-analytics-connectors-spark-4.1_2.13-<version>.jar` |

Use the jar of the Spark line your cluster runs. It carries the adapter, the
Java binding of the connector API library, and the native libraries for
`linux_amd64`, `linux_arm64`, and `osx_arm64`, so the same jar works on every
node whatever its platform, and the package of any platform carries the same
jars. Spark, Scala, and SLF4J are not in it, because the cluster provides
them. The license texts of what the jar carries are under its
`META-INF/third-party/`, and in the package's `LICENSES/spark/`.

The Linux libraries need glibc 2.28 or later, as the package does.

### Native libraries

The adapter calls two native libraries: the connector API library,
`libconnector_api`, and a JNI library, `libconnector_api_jni`, that calls it.
Each JVM takes the JNI library from the jar. It opens the jar's
`libconnector_api` unless [`libraryFile`](#library-settings) names another
file, such as the distribution package's `lib/libconnector_api.so`.

The jar's `libconnector_api` contains the package's connectors except those
that need a native library from the package's `lib/`: on Linux, it has no
SQL Server through ODBC connector. To use that connector, set `libraryFile` to
the package's `lib/libconnector_api.so` and `odbcDriverDirectory` to its
`odbc-drivers`, on every node.

::: details Where the native libraries are extracted
Each JVM extracts the libraries it takes from the jar into a subdirectory,
named by each file's SHA-256, of `scalardb-analytics-connector-<user>` in
`java.io.tmpdir`. The JVM system property
`scalardb.analytics.connector.extractDirectory` names another directory. The
directory must be owned by the user that runs the JVM and writable by no one
else.
:::

### Putting the jar on the classpath

Add the jar when Spark starts, with `--jars`, `spark.jars`, or
`spark.driver.extraClassPath` and `spark.executor.extraClassPath`:

```sh
spark-submit --jars spark/scalardb-analytics-connectors-spark-4.1_2.13-<version>.jar ...
```

::: warning Not per session
Do not add the jar to a running session, such as with `ADD JAR` or as a Spark
Connect artifact. The JNI library loads from one class loader per JVM, so the
adapter then fails to load, with a message that says why.
:::

## Library settings

The connector API library's settings apply to the whole process. The adapter
reads them from the Spark configuration the application starts with, such as
`--conf` options or `spark-defaults.conf`:

| Key | Value | When it is not set |
| --- | --- | --- |
| `spark.scalardb.analytics.connectors.adbcDriverDirectory` | The directory from which ADBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`; otherwise none |
| `spark.scalardb.analytics.connectors.odbcDriverDirectory` | The directory from which ODBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY`; otherwise none |
| `spark.scalardb.analytics.connectors.libraryFile` | An existing `libconnector_api` to open instead of the one on the classpath, such as the distribution package's `lib/libconnector_api.so` | The one on the classpath |

```sh
spark-submit \
  --conf spark.scalardb.analytics.connectors.adbcDriverDirectory=/opt/scalardb-analytics-connectors/adbc-drivers \
  --jars /opt/scalardb-analytics-connectors/spark/scalardb-analytics-connectors-spark-4.1_2.13-<version>.jar ...
```

The environment variables are the ones the
[DuckDB extension](./duckdb.md#driver-directories) reads.

- An empty value counts as not set.
- A relative path is resolved against the working directory of each JVM. On
  YARN or Kubernetes, drivers shipped with `spark.archives` can be named by
  the directory they are unpacked to, which is the same on every executor.
- Each JVM reads the settings once, when it first uses the library. A later
  `SparkContext` in the same JVM uses the library as it was initialized.

::: warning Set the environment variables on the executors too
The driver and each executor read the environment variables of their own
JVM. On a cluster, set them for the executors as well, such as with
`spark.executorEnv.SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`. The
`spark.scalardb.analytics.connectors.*` keys reach every executor with the
configuration.
:::

::: details Why only the startup configuration
The adapter does not read these keys from the session's SQL configuration.
A SQL user can change that configuration with `SET`, and the driver
directories name native code that the process loads. The settings also apply
to the whole process, so they are not options of one catalog.
:::

When the process has already initialized the library, such as an application
that embeds Spark or the DuckDB extension loaded in the same process, the
adapter uses the library as it is and ignores its own settings. It never
shuts the library down.

::: tip Spark and DuckDB in one process
When the process also loads the DuckDB extension, set `libraryFile` to the
file the extension uses, so that the process holds one instance of the
library. Also set it when an application in the process opened a library file
itself through the Java binding, with `ConnectorLibrary.load`: a JVM opens
one library file.
:::

Each JVM logs the library file and the driver directories at INFO. An
error names the key or environment variable a value came from, never the
path. A failed initialization is not kept: the next use tries again.

## Configuring a catalog

A catalog is configured with keys under `spark.sql.catalog.<name>`. The
catalog class is `com.scalar.db.analytics.connector.spark.SparkConnectorCatalog`,
`connector` names the connector, and each `option.<name>` is one of the
connector's connection options:

```properties
spark.sql.catalog.pg                  = com.scalar.db.analytics.connector.spark.SparkConnectorCatalog
spark.sql.catalog.pg.connector        = postgresql
spark.sql.catalog.pg.option.host      = 127.0.0.1
spark.sql.catalog.pg.option.port      = 5432
spark.sql.catalog.pg.option.database  = postgres
spark.sql.catalog.pg.option.user      = postgres
spark.sql.catalog.pg.option.password  = ...
```

```sql
SHOW NAMESPACES IN pg;
SHOW TABLES IN pg.public;
DESCRIBE TABLE pg.public.orders;
```

Each connector's page lists its name and its connection options
([Connectors](../connectors.md)). The name is the one its page gives for
ATTACH.

### Catalog options

| Key under `spark.sql.catalog.<name>.` | Value | When it is not set |
| --- | --- | --- |
| `connector` | The connector's name, such as `postgresql` | Required |
| `option.<name>` | The connection option `<name>` | The connector's default, if it has one |
| `connectionTimeout` | The limit on connecting while the Data Source and its sessions open ([Timeouts](#timeouts)) | `30s` |
| `metadataTimeout` | The limit on each namespace list, table list, and table description ([Timeouts](#timeouts)) | `60s` |
| `readTimeout` | The limit on each read, from the task's first request for rows until the read ends ([Timeouts](#timeouts)) | `24h` |

- `connector` and the timeout keys match in any case. An option's name is
  passed as it is spelled, and must be spelled as the connector names it.
- Any other key fails the catalog, so that a misspelled key is not ignored.
- An error about a key names the key, never its value.
- The [library settings](#library-settings) are not catalog options.

Every value in the Spark configuration is text. The connector checks each
option's value against the option's type: an Integer option takes a decimal
integer, such as `5432`, and a Boolean option takes `true` or `false`. An
option the connector does not declare fails, as does a missing required one.

Spark initializes a catalog when a session first uses it. The catalog then
initializes the connector API library if no one has, and opens the Data
Source. When that fails, the statement fails, and the next use of the catalog
tries again with the keys then set.

::: warning Secrets in the Spark UI and event logs
The adapter writes no connection option's value to an error message, a log
line, or a table property. Spark itself shows its configuration, including
the catalog keys, in the Environment tab of its UI, in event logs, and in the
output of `SET`. It redacts the values whose keys match
`spark.redaction.regex`, whose default on Spark 4.0 and 4.1 is
`(?i)secret|password|token|access[.]?key|credential`.

The default matches options such as `option.password` and
`option.secret_access_key`, but not every secret option. The Salesforce
connector's `private_key` is one it misses. For each secret option set that
the regex does not match, the catalog logs a warning that names the key.
Extend the regex when the application starts, such as by appending
`|private_key`; it cannot be changed later.
:::

::: warning Credentials travel to the executors
Each executor opens the Data Source with the catalog's connection options,
which the driver sends inside each task: the Spark configuration of an
executor may not hold them. Spark serializes tasks and may keep them in its
block manager on local disk. Enable Spark's RPC encryption, so that the
credentials never cross the network in clear, and the encryption of local
disk I/O:

```properties
spark.authenticate            = true
spark.network.crypto.enabled  = true
spark.io.encryption.enabled   = true
```

Without these, anyone who can read the network between the driver and the
executors, or the executors' local directories, can read the credentials.
:::

::: info A SQL user can define a catalog
A SQL user can define a catalog with `SET spark.sql.catalog.<name>...`, as
with any Spark catalog, and open a Data Source from the driver with any
connection options. This cannot make the process load native code, because
the driver directories are not catalog options.
:::

## The catalog

### Namespaces and tables

| Spark object | What it holds |
| --- | --- |
| Namespace | One of the Data Source's readable namespaces |
| Table | One of the namespace's tables, with the columns that have a Spark type |

A Spark namespace is the source's name path as it is. Every connector today
has one-name namespaces, such as a PostgreSQL schema or Salesforce's
`sobjects`, so in `pg.public.orders` the namespace is `public` and the table
is `orders`. A path of several names, such as a catalog and a schema, would
be a nested namespace, as in `pg.main.public.orders`: the catalog lists
`main`, and `main` lists `main.public`.

Names match exactly as the source spells them, without case folding.

### Columns without a Spark type

A table's schema holds the columns that have a Spark type, in the source's
order, with their nullability. A column is left out of it when:

- it has no [Analytics type](./analytics-types.md): the connector does not
  support its type, or could not read it
  ([Unsupported columns](./analytics-types.md#unsupported-columns)); or
- its Analytics type has no Spark type, such as a Decimal of more than 38
  digits ([Type mapping](#type-mapping)).

Naming such a column fails as an unknown column, and `SELECT *` and
`DESCRIBE` leave it out without an error or a warning.

### Table properties

Each table has these properties, which `SHOW TBLPROPERTIES` and
`DESCRIBE TABLE EXTENDED` show:

| Property | Value |
| --- | --- |
| `scalardb.analytics.table_kind` | `TABLE`, `VIEW`, `EXTERNAL`, or the source's own term for another kind |
| `scalardb.analytics.complete` | `true`, or `false` when the table metadata is incomplete: an item could not be read, or the source may hide columns the credential may not read |
| `scalardb.analytics.omitted_columns` | The columns left out of the schema, each with the reason; absent when none is |

::: tip Finding columns that were left out
`SELECT *` gives no sign that a column was left out. Check the table's
properties:

```sql
SHOW TBLPROPERTIES pg.public.orders ('scalardb.analytics.omitted_columns');
```

The value reads, for example, `area (geometry has no Analytics type)`.
:::

The adapter uses only part of the connector's
[table metadata](./glossary.md#table-metadata): the columns, their Spark
types, their nullability, and the properties above. It creates no keys in
Spark and carries no comments from the source, and it does not expose
[source metadata](./source-metadata.md).

### Tables that cannot be read

Listings, such as `SHOW NAMESPACES` and `SHOW TABLES`, show only the
namespaces and tables the connector could read. Naming a table, or a
namespace inside a range the connector could not read, fails rather than
reporting it missing. The connector's reason may carry text from the source,
so the error leaves it out.

| What the connector reports for a table | In Spark |
| --- | --- |
| Its metadata, complete or incomplete | The table, with the columns that were read |
| It does not exist | The table does not exist, as for any missing Spark table |
| Permission denied | Fails: the table exists, and the credential may not read it |
| Not found | Fails: the source hides tables the credential may not read, so the table may exist |

### Freshness

Nothing is cached. Each time Spark looks up a table, the catalog reads its
metadata again, so a query sees the source's current columns. A table whose
columns change at the source between planning and reading fails the read
with the `does not exist` or `schema mismatch` kind; run the query again.

Each catalog keeps its own sessions with the Data Source, so that requests
from several threads run at once. Each `SparkSession` has catalogs of its own,
with Data Sources of their own. Spark never closes a catalog, so the Data
Sources close when the Spark application ends.

## Reading tables

A query reads a table of the catalog as it reads any Spark table:

```sql
SELECT id, amount FROM pg.public.orders WHERE amount > 100 AND status = 'open';
```

Each scan of a table is planned on the driver and read by one task on an
executor, as one result from the connector, so a query that reads several
tables reads them in parallel.

### Planning on the driver

Spark hands the scan of a table its filters and the columns the query needs.
The adapter offers them to the connector as one request, and the connector
returns how much of it runs at the source ([Pushdown](#pushdown)). The
adapter plans each scan once, when Spark first needs it, on a session of the
catalog. A scan Spark builds only to ask for statistics, as
`DESCRIBE TABLE EXTENDED` does, is not planned.

### Reading on executors

The driver sends the planned read to the executor in the task, with the
catalog's connector, connection options, and timeouts. The task initializes
the executor's connector API library if no one has
([Library settings](#library-settings)), opens the Data Source, reads, and
closes the Data Source when the task ends, however it ends. The executor
never plans again.

::: warning The same jar on the driver and the executors
A planned read is valid only for the version of the connector API library
that planned it. Load the same adapter jar, and the same `libraryFile` if you
set one, on the driver and on every executor.
:::

Rows arrive in Arrow batches and become Spark columnar batches, without a
copy where Spark reads the Arrow data as the mapped type
([Type mapping](#type-mapping)).

A read that fails fails its task with `SparkConnectorException`, as the
catalog's errors do ([What fails](#what-fails)):

```text
ScalarDB Analytics could not read pg.public.orders in catalog pg: connection: ... (Data Source code 08006)
```

Rows the read returned before the error are discarded with the task.

## Pushdown

A filter and the choice of columns may run at the source, so that the source
sends fewer rows and columns ([Pushdown](./pushdown.md)). A pushdown never
changes the rows a query returns: Spark applies every filter again after the
scan, whether or not it ran at the source.

### What the adapter offers

Each filter Spark hands to the scan is offered whole or not at all:

| Spark predicate | Offered |
| --- | --- |
| `=`, `<>`, `<`, `<=`, `>`, `>=` | Between a column and a constant of the column's Spark type, or between two columns of one Analytics type, where the type mapping offers the comparison ([Type mapping](#type-mapping)) |
| `<=>` | With a null constant, as `IS NULL`; with another constant, as `IS NOT NULL` and `=` |
| `IN` | As `=` with each value; not offered when a value is null |
| `IS NULL`, `IS NOT NULL` | On a column of any type |
| `AND`, `OR`, `NOT` | When every part is offered |

Not offered, and so applied by Spark alone:

- comparisons with a null constant;
- casts and functions, such as `LIKE` and other string predicates;
- fields inside a struct;
- constants a column's type does not hold, such as a negative number for an
  unsigned column;
- a comparison of a column with a constant of another type, which Spark
  compares through a cast.

::: details Limits on very large filters
Long `IN` lists and many filters are offered as balanced trees of `OR` and
`AND`. A filter whose parts nest more than 16 deep, such as an `IN` list of
more than 32,768 values, is not offered. Of a scan's filters, at most the
first 256 that can be offered are.
:::

The columns offered are the ones the query needs. A query that needs none,
such as `SELECT count(*)`, reads one column.

### When part of the request stays in Spark

The connector may run only part of a request at the source and leave the
rest, a filter or a choice of columns, to the engine. The adapter then runs
that rest in the executor's read, over the rows the source sends, before
Spark sees them. The source is read once. This includes the fully local
case, where the source sends the table's rows and the whole filter and column
choice run in the read.

The read runs these parts of what the connector leaves, each with the meaning
of its [Analytics type](./analytics-types.md#comparison-rules):

| Part | In the read |
| --- | --- |
| A column or a constant | A column that has a Spark type, or a constant of the type it is compared with |
| `=`, `<>`, `<`, `<=`, `>`, `>=` | The comparisons the type mapping offers for the type ([Type mapping](#type-mapping)); null when a side is null |
| `IS NULL`, `IS NOT NULL` | On a column of any type |
| `AND`, `OR`, `NOT` | With SQL's three-valued logic: `false AND null` is false, `true OR null` is true, and `NOT null` is null |

Each comparison compares as its Analytics type does, over the Spark values:
-0 equals +0, NaN equals NaN and orders after every other number, text by its
UTF-8 bytes, binary by unsigned bytes, Time by its fixed-width text, and
unsigned integers in their wider Spark type.

### When the adapter cannot use the connector's answer

The adapter does not use an answer that leaves anything else to the engine,
such as a function or a cast, or that it cannot otherwise run in the read.
It then offers less:

1. The needed columns of the rows that satisfy every offered filter.
2. The needed columns of every row, when the query has filters.

Either gives the query's rows, because Spark applies every filter again; the
second only reads more from the source. When neither request gets an answer
the adapter can use, the query fails with `SparkConnectorException`
(`could not plan a read`). A planning error, such as `connection`, fails the
query with its kind.

::: tip A filter that cannot run whole at the source
When a connector runs only part of a query's filter at the source, the rest
runs in the read, and the source sends every row that its part of the filter
keeps. On PostgreSQL, one condition that cannot run there keeps the whole
filter in the read, so the source sends every row of the table
([How much of a filter moves](./pushdown.md#how-much-of-a-filter-moves)).
:::

### Seeing what ran at the source

The scan's description, which `EXPLAIN` and Spark's UI show, names the
filters offered in the request the adapter used, the columns the source
reads, and the operators that run in the read, outermost first:

```text
ScalarDBAnalyticsScan pg.public.orders PushedPredicates: [amount > 100, status = 'open'], ReadColumns: [id, amount, status], LocalPlan: []
```

| `LocalPlan` | Meaning |
| --- | --- |
| `[]` | Every offered filter and the column choice run at the source |
| `[Project]` | The filters run at the source, and the column choice in the read |
| `[Filter]` or `[Project, Filter]` | Part or all of the filter runs in the read |

`PushedPredicates` lists the filters offered, not only the ones that run at
the source. When the adapter used the second request, it is empty, and the
driver log says so at INFO.

## What fails

| Statement | Result |
| --- | --- |
| Writes and DDL | Fail: the catalog is read-only |
| Streaming reads | Refused: a table supports batch reads only |
| A read of a table with no column that has a Spark type | Fails |
| A use of a catalog whose options are invalid or whose Data Source cannot be opened | Fails, naming the key or the error's kind |

A failed connector request throws
`com.scalar.db.analytics.connector.spark.SparkConnectorException`. Its message
says what the adapter was doing, the error's kind, and the source's error
code when there is one:

```text
ScalarDB Analytics could not read the table metadata of public.orders in catalog pg: connection: ... (Data Source code 08006)
```

The source's own message may contain data, so the exception's message leaves
it out. Its cause, a `com.scalar.db.analytics.connector.ConnectorException`,
holds it with the error's kind and whether the error is
[retryable](./glossary.md#retryable). The adapter does not retry a failed
request.

::: details Error kinds
A retryable error is one where sending the same request again, unchanged,
may succeed. Each kind has a default, in the last column. A connector can
override it for a particular error.

| Kind | Meaning | Retryable |
| --- | --- | --- |
| `invalid settings` | Connection or library settings are invalid | No |
| `connection` | The Data Source cannot be reached, or the connection broke | Yes |
| `authentication` | Authentication failed | No |
| `permission denied` | The credential lacks the privilege to read a particular target | No |
| `invalid request` | The request's shape or range is invalid | No |
| `invalid state` | The call order or session state prevents accepting the request | No default |
| `does not exist` | A table or column the query references no longer exists at the source | No |
| `schema mismatch` | A column's current type or nullability no longer matches the table shape used for planning | No |
| `not found` | A table or column is not found at the source, and the connector cannot tell whether it was removed or is hidden for lack of privilege | No |
| `data` | A value that cannot be carried exactly was encountered | No |
| `cancellation` | The caller cancelled | No |
| `timeout` | The specified time was exceeded | Yes |
| `resource` | The source or the connector ran out of a resource such as connections or memory | Yes |
| `data source` | The Data Source could not run the request for another reason | The connector decides from the source's error |
| `internal` | A defect in the connector | No |

:::

## Timeouts

Three catalog options limit how long a request to the Data Source may take.
Each is a positive Spark time string, such as `30s`, `500ms`, or `5min`; a
number alone is milliseconds.

| Catalog option | Limits | Default |
| --- | --- | --- |
| `connectionTimeout` | Connecting while the Data Source and its sessions open, on the driver and in each reading task | `30s` |
| `metadataTimeout` | Each namespace list, table list, and table description | `60s` |
| `readTimeout` | Each read, from the task's first request for rows until the read ends | `24h` |

```properties
spark.sql.catalog.pg.metadataTimeout = 2min
```

A request over its limit fails with the `timeout` kind. The pushdown
requests that plan a read on the driver
([Planning on the driver](#planning-on-the-driver)) have no limit: the
adapter passes them no timeout.

When Spark kills a task, as when a job is cancelled, the adapter cancels the
task's read, also while the read waits for the source. It checks every
100 ms whether Spark killed a reading task.

::: warning Cancelling a query does not cancel planning or catalog requests
Spark gives catalog calls and planning on the driver no way to be cancelled,
so cancelling a query does not stop such a request already sent to the Data
Source. The request ends when the source answers or its limit, if it has
one, passes. Connecting cannot be cancelled at all.
:::

## Type mapping

Each [Analytics type](./analytics-types.md) maps to one Spark type, the same
on Spark 4.0 and 4.1. Read [Analytics types](./analytics-types.md) for what
each type and its comparison rules mean. The columns of the table below:

- **Loss**: what the Spark type does not keep.
- **Offered to the connector**: the comparisons the adapter may hand to the
  connector, between a column and a constant or between two columns
  ([What the adapter offers](#what-the-adapter-offers)). The adapter offers
  a comparison only where Spark compares the mapped type as the
  [Analytics comparison](./analytics-types.md#comparison-rules) does, so that
  it means the same at the source and in Spark. `IS NULL` and `IS NOT NULL`
  are offered for every type.

| Analytics type | Spark type | Loss | Offered to the connector |
| --- | --- | --- | --- |
| Boolean | BooleanType | None | Equality and ordering |
| Byte, SmallInt, Int, BigInt | ByteType, ShortType, IntegerType, LongType | None | Equality and ordering |
| UnsignedByte, UnsignedSmallInt, UnsignedInt | ShortType, IntegerType, LongType | Spark has no unsigned integers. The next wider signed type holds every value, but no longer says that values are never negative. | Equality and ordering, with a constant in the unsigned range |
| UnsignedBigInt | DecimalType(20, 0) | Spark's widest integer is signed 64-bit. A 20-digit decimal holds every value, but is no longer an integer type. | Equality and ordering, with a constant in the unsigned range |
| Float, Double | FloatType, DoubleType | None | Equality and ordering: Spark compares as the type does, with NaN equal to NaN and after every other value, and -0 equal to +0 |
| Decimal(p, s), p ≤ 38, s ≥ 0 | DecimalType(p, s) | None | Equality and ordering |
| Decimal(p, s), s < 0, p − s ≤ 38 | DecimalType(p − s, 0) | The declared precision[^negative-scale] | None |
| Decimal(p, s), p > 38 or p − s > 38 | Not mapped | Left out of the table's schema[^wide-decimal] | — |
| Text | StringType | None | Equality and ordering, under Spark's default collation, `UTF8_BINARY`[^collation] |
| Blob | BinaryType | None | Equality and ordering |
| Date | DateType | None | Equality and ordering |
| Time | StringType | The time-of-day type: the value is the text `HH:mm:ss.SSSSSS`[^time] | Equality and ordering, with a constant in the form `HH:mm:ss.SSSSSS`[^time-constant] |
| Timestamp | TimestampNTZType | None | Equality and ordering |
| TimestampTz | TimestampType | None; Spark shows the instant in the session time zone | Equality and ordering |
| Duration | DayTimeIntervalType(DAY, SECOND) | None: microseconds, as Spark reads a duration | Equality and ordering |
| Interval | CalendarIntervalType | Nanoseconds are truncated to microseconds | None: Spark does not compare intervals |
| Array(T) | ArrayType of T's type, with the element nullability | As T | None |
| Map(K, V) | MapType of K's and V's types, with the value nullability | As K and V | None |
| Struct(...) | StructType of the fields' types, with their names and nullability | As each field | None |
| Uuid | StringType | The type's meaning; the values are strings | Equality, with a constant in the canonical lowercase form |
| Json | StringType | The JSON type; the text is kept | Equality: the text is compared |
| Enum | StringType | The member set and order | Equality, with a member's label |
| Year | ShortType | The meaning of a year | Equality |
| TimeWithTimeZone | StringType | The time-of-day meaning; the text is kept | None: text equality differs from the type's for text in another form |

An Array, Map, or Struct with a part that has no Spark type, such as an Array
of Decimal(50, 2), has no Spark type either, and its column is left out of
the table's schema.

[^negative-scale]: Spark refuses a negative scale by default. A scale of 0
    with −s more digits holds every value: Decimal(10, −2) becomes
    DecimalType(12, 0).
[^wide-decimal]: Spark decimals hold at most 38 digits.
[^time]: Spark 4.0 has no time-of-day type. The fixed width of the text keeps
    the order and equality of the times.
[^collation]: Under `UTF8_BINARY`, Spark compares text by its UTF-8 bytes, as
    Text compares. The table's text columns have that collation.
[^time-constant]: A constant in another form, such as `'10:20:30'`, compares
    differently as text, so its comparison is not offered and runs in Spark.
