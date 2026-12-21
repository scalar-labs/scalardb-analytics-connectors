# Using with Spark

The Spark adapter is a jar that adds Data Sources to Apache Spark as
catalogs. Each catalog is one read-only Data Source, such as one PostgreSQL
database or one Salesforce org, with its namespaces and tables.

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

::: warning In development: tables cannot be read yet
This version of the adapter lists a Data Source's namespaces and tables and
describes each table, but does not read tables. Spark refuses a query that
reads one while it analyzes the query, with
`UNSUPPORTED_FEATURE.TABLE_OPERATION`.
:::

::: warning Only Spark 4.0 and 4.1, on Java 17 or later
One jar is built for each Spark release line, 4.0 and 4.1, against Spark 4.0.5
and 4.1.4. Spark 4 is published for Scala 2.13 only, so each jar is for Scala
2.13. The jars target Java 17, the oldest Java that Spark 4 runs on.
:::

## Getting the jar

The distribution package does not carry the Spark adapter yet. Build it from
the repository, in its development shell:

```sh
nix develop --command gradle :scalardb-analytics-connectors-spark:build
```

| Spark line | Jar |
| --- | --- |
| 4.0 | `adapters/spark/build/libs/scalardb-analytics-connectors-spark-4.0_2.13.jar` |
| 4.1 | `adapters/spark/build/libs/scalardb-analytics-connectors-spark-4.1_2.13.jar` |

Use the jar of the Spark line your cluster runs. It carries the adapter and
the Java binding of the connector API library. Spark, Scala, and SLF4J are not
in it, because the cluster provides them.

### Native libraries

The adapter calls two native libraries: the connector API library,
`libconnector_api`, and a JNI library, `libconnector_api_jni`, that calls it.

::: warning The jar does not carry the native libraries yet
The JNI library is always taken from the classpath, and the jar does not
carry it yet for any platform. Until it does, the jar loads only on a
classpath that also holds both libraries of the running platform, as the
resources `com/scalar/db/analytics/connector/native/<platform>/<file>`, where
`<platform>` is `linux-x86_64`, `linux-aarch64`, or `osx-aarch64`.
:::

The adapter opens the `libconnector_api` on the classpath, unless
[`libraryFile`](#library-settings) names another file, such as the
distribution package's `lib/libconnector_api.so`.

::: details Where the native libraries are extracted
Each JVM extracts the libraries it takes from the classpath into a
subdirectory, named by each file's SHA-256, of
`scalardb-analytics-connector-<user>` in `java.io.tmpdir`. The JVM system
property `scalardb.analytics.connector.extractDirectory` names another
directory. The directory must be owned by the user that runs the JVM and
writable by no one else.
:::

### Putting the jar on the classpath

Add the jar when Spark starts, with `--jars`, `spark.jars`, or
`spark.driver.extraClassPath` and `spark.executor.extraClassPath`:

```sh
spark-submit --jars scalardb-analytics-connectors-spark-4.1_2.13.jar ...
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
  --jars scalardb-analytics-connectors-spark-4.1_2.13.jar ...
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
metadata again, so a query sees the source's current columns.

Each catalog keeps its own sessions with the Data Source, so that requests
from several threads run at once. Each `SparkSession` has catalogs of its own,
with Data Sources of their own. Spark never closes a catalog, so the Data
Sources close when the Spark application ends.

## What fails

| Statement | Result |
| --- | --- |
| Writes and DDL | Fail: the catalog is read-only |
| Reads of a table | Refused while Spark analyzes the query (`UNSUPPORTED_FEATURE.TABLE_OPERATION`), in this version |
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

Two catalog options limit how long a request to the Data Source may take.
Each is a positive Spark time string, such as `30s`, `500ms`, or `5min`; a
number alone is milliseconds.

| Catalog option | Limits | Default |
| --- | --- | --- |
| `connectionTimeout` | Connecting while the Data Source and its sessions open | `30s` |
| `metadataTimeout` | Each namespace list, table list, and table description | `60s` |

```properties
spark.sql.catalog.pg.metadataTimeout = 2min
```

A request over its limit fails with the `timeout` kind.

::: warning Cancelling a query does not cancel a catalog request
Spark gives a catalog call no way to be cancelled, so cancelling a query does
not stop a request already sent to the Data Source. The request ends when the
source answers or its limit passes. Connecting cannot be cancelled at all.
:::

## Type mapping

Each [Analytics type](./analytics-types.md) maps to one Spark type, the same
on Spark 4.0 and 4.1. **Loss** says what the Spark type does not keep.

| Analytics type | Spark type | Loss |
| --- | --- | --- |
| Boolean | BooleanType | None |
| Byte, SmallInt, Int, BigInt | ByteType, ShortType, IntegerType, LongType | None |
| UnsignedByte, UnsignedSmallInt, UnsignedInt | ShortType, IntegerType, LongType | Spark has no unsigned integers. The next wider signed type holds every value, but no longer says that values are never negative. |
| UnsignedBigInt | DecimalType(20, 0) | Spark's widest integer is signed 64-bit. A 20-digit decimal holds every value, but is no longer an integer type. |
| Float, Double | FloatType, DoubleType | None |
| Decimal(p, s), p ≤ 38, s ≥ 0 | DecimalType(p, s) | None |
| Decimal(p, s), s < 0, p − s ≤ 38 | DecimalType(p − s, 0) | The declared precision[^negative-scale] |
| Decimal(p, s), p > 38 or p − s > 38 | Not mapped | Left out of the table's schema[^wide-decimal] |
| Text | StringType | None |
| Blob | BinaryType | None |
| Date | DateType | None |
| Time | StringType | The time-of-day type: the value is the text `HH:mm:ss.SSSSSS`[^time] |
| Timestamp | TimestampNTZType | None |
| TimestampTz | TimestampType | None; Spark shows the instant in the session time zone |
| Duration | DayTimeIntervalType(DAY, SECOND) | None: microseconds, as Spark reads a duration |
| Interval | CalendarIntervalType | Nanoseconds are truncated to microseconds |
| Array(T) | ArrayType of T's type, with the element nullability | As T |
| Map(K, V) | MapType of K's and V's types, with the value nullability | As K and V |
| Struct(...) | StructType of the fields' types, with their names and nullability | As each field |
| Uuid | StringType | The type's meaning; the values are strings |
| Json | StringType | The JSON type; the text is kept |
| Enum | StringType | The member set and order |
| Year | ShortType | The meaning of a year |
| TimeWithTimeZone | StringType | The time-of-day meaning; the text is kept |

An Array, Map, or Struct with a part that has no Spark type, such as an Array
of Decimal(50, 2), has no Spark type either, and its column is left out of
the table's schema.

[^negative-scale]: Spark refuses a negative scale by default. A scale of 0
    with −s more digits holds every value: Decimal(10, −2) becomes
    DecimalType(12, 0).
[^wide-decimal]: Spark decimals hold at most 38 digits.
[^time]: Spark 4.0 has no time-of-day type. The fixed width of the text keeps
    the order and equality of the times.
