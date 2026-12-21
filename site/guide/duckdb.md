# Using with DuckDB

The DuckDB extension attaches each Data Source to DuckDB as one read-only
catalog. A Data Source is one source you configure with connection options,
such as one PostgreSQL database or one Salesforce org. You query its tables
with ordinary SQL, and DuckDB runs filters and projections at the source when
the connector can run them there ([Pushdown](./pushdown.md)).

::: warning Access goes directly to the source
The extension reads directly from the source with the credentials you give
it, not through ScalarDB Analytics' catalog and access control. Only the
source's own privileges for those credentials decide what a query can read.

Through [ScalarDB Analytics](./glossary.md#scalardb-analytics), an engine
would instead plan with the table metadata stored in its
[Physical Catalog](./glossary.md#physical-catalog) when a Data Source was
registered, and ScalarDB Analytics' authentication and authorization would
decide what a user sees. [Registration](./glossary.md#registration) is a
Physical Catalog step that DuckDB users do not perform.
:::

::: warning Only DuckDB v1.5.6
The extension uses DuckDB's C++ API, so it works only with DuckDB v1.5.6.
:::

## Loading the extension

The extension is `duckdb/scalardb_analytics_connectors.duckdb_extension` in the
[distribution package](./getting-started.md#install-the-package).

::: warning Unsigned extension
The extension is [unsigned](./glossary.md#unsigned-extension), so DuckDB loads
it only with unsigned extensions allowed:

| Client | How to allow unsigned extensions |
| --- | --- |
| DuckDB CLI | Start it with `duckdb -unsigned` |
| DuckDB JDBC driver | Open the connection with the property `allow_unsigned_extensions` set to `true` |

The package is tested by loading the extension both ways.
:::

```sql
LOAD 'duckdb/scalardb_analytics_connectors.duckdb_extension';
```

The extension finds the connector API library in the package's `lib`
directory, beside its own.

### Driver directories

The extension reads the ADBC and ODBC driver directories from environment
variables:

| Variable | When it is not set |
| --- | --- |
| `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY` | The package's `adbc-drivers` directory |
| `SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY` | The package's `odbc-drivers` directory |

Set them before DuckDB loads the extension.

::: details Why environment variables and not DuckDB settings
DuckDB applies an extension's own settings only after loading it, so a setting
would come too late. A DuckDB setting also must not name a directory: any SQL
user who can set it could make the process load a native library.
:::

::: details An application that already initializes the connector API library
An application can initialize the connector API library itself and then load
the extension through a DuckDB binding that can only load extensions, such as a
JDBC or Python driver. The extension then uses the library as it is:

1. The application initializes the library with its own settings.
2. It loads the extension into DuckDB. The extension's driver directories are
   not used.
3. It shuts the library down only after DuckDB has closed the catalogs the
   extension attached.

Otherwise the extension initializes the library when DuckDB loads it and never
shuts it down, because DuckDB does not unload extensions.
:::

## Attaching a Data Source

A Data Source attaches with the `scalardb_analytics_connectors` type, in one of
three ways:

| Way | Connection options are in | Credentials appear in statements and the query log |
| --- | --- | --- |
| [ATTACH with options](#attach-with-options) | The ATTACH statement | Yes |
| [ATTACH with a secret](#attach-with-a-secret) | A DuckDB secret | No, when the application binds them to variables; yes, when they are written in the statement, as in the DuckDB CLI |
| [Definitions file](#attach-from-a-definitions-file) | A JSON file | No |

Each connector's page lists its connection options
([Connectors](../connectors.md)).

### ATTACH with options

The first argument, the path, names the connector, and every other option is
a connection option of that connector:

```sql
ATTACH 'postgresql' AS pg (TYPE scalardb_analytics_connectors,
    host '127.0.0.1', port 5432, database 'postgres', user 'postgres', password '...');
SELECT * FROM pg.public.orders WHERE id = 1;
```

Each option has the value type the connector declares: a string, a 64-bit
integer, or a boolean.

- A value of another type is rejected, not converted: `port '5432'` fails
  where `port 5432` is accepted.
- An option the connector does not declare fails the ATTACH.

### ATTACH with a secret

A DuckDB secret of the `scalardb_analytics_connectors` type holds one Data
Source's connection options, so that the ATTACH carries none of them.

In the DuckDB CLI, write the options in the secret:

```sql
CREATE TEMPORARY SECRET pg_source (TYPE scalardb_analytics_connectors,
    PROVIDER postgresql, host '127.0.0.1', port 5432, database 'postgres',
    user 'postgres', password '...');
ATTACH '' AS pg (TYPE scalardb_analytics_connectors, SECRET pg_source);
```

The password is then part of the `CREATE SECRET` statement's text, though
not of the ATTACH. To keep credentials out of DuckDB's query log from the
CLI, use a [definitions file](#attach-from-a-definitions-file).

An application can bind the credential to a variable instead. It then
appears in no statement text and in no entry of DuckDB's query log:

```sql
SET VARIABLE pw = ?;  -- bound by the application
CREATE TEMPORARY SECRET pg_source (TYPE scalardb_analytics_connectors,
    PROVIDER postgresql, host '127.0.0.1', port 5432, database 'postgres',
    user 'postgres', password getvariable('pw'));
RESET VARIABLE pw;
ATTACH '' AS pg (TYPE scalardb_analytics_connectors, SECRET pg_source);
```

| Step | Behavior |
| --- | --- |
| Creating the secret | The `PROVIDER` is the connector, and the parameters are its connection options. DuckDB casts each value to the declared type, so here `port '5432'` is accepted. An option the connector does not declare fails. |
| Listing secrets | Options the connector declares secret, such as a password, are redacted in `duckdb_secrets()`. |
| Attaching | The ATTACH takes the connector and every connection option from the secret. It takes no other option, and its path is empty or the secret's connector. |

::: tip Persistent secrets
Whether secrets may persist is DuckDB's setting, `allow_persistent_secrets`. A
persistent secret is stored by DuckDB, not by the extension.
:::

### Attach from a definitions file

`PRAGMA scalardb_analytics_attach('<file>')` attaches every Data Source a JSON
file lists, each as its own catalog. The entries below are abbreviated: each
connector's page lists the options it requires
([Connectors](../connectors.md)).

```json
[
  {"name": "pg", "connector": "postgresql", "options": {"host": "127.0.0.1", "password": "..."}},
  {"name": "sales", "connector": "mysql", "options": {"host": "..."}}
]
```

```sql
PRAGMA scalardb_analytics_attach('sources.json');
```

The pragma attaches the Data Sources directly, not through generated ATTACH
statements, so the connection options never appear in DuckDB's query log.

| Key | Rule |
| --- | --- |
| `name` | Required, a non-empty string. Names are unique, ignoring case. |
| `connector` | Required, a non-empty string. |
| `options` | Optional. Its values are strings, integers, or booleans. Its keys are none of the options DuckDB takes for itself in ATTACH[^reserved]. |

A file that breaks a rule is rejected with a message that names the entry and
the key, never the value.

Option values are checked as in ATTACH, not cast as in a secret: a JSON
value must have the option's declared type, so `"port": 5432` is accepted and
`"port": "5432"` fails.

The extension reads the file with DuckDB's `read_json_objects` function, so
the file name is resolved as that function resolves it.

Either every entry is attached or none is: when one fails, the ones attached
before it are detached.

::: warning Credentials are plain text
The file's connection options, including credentials, are plain text. Protect
the file accordingly.
:::

::: info Run the pragma in its own batch
DuckDB resolves a PRAGMA while it parses a batch of statements. Run the pragma
in a batch after the one that loads the extension, not in the same batch.
:::

[^reserved]: `type`, `read_only`, `readonly`, `read_write`, `readwrite`,
    `hidden`, `default_table`, and `recovery_mode`.

## The attached catalog

### Schemas and tables

| DuckDB object | What it holds |
| --- | --- |
| Schema | One of the Data Source's readable namespaces |
| Table | One of the namespace's tables, with the columns that have an [Analytics type](./analytics-types.md) |

A namespace is identified by its name path: the sequence of names that leads
to it at the source. A schema is named by that path joined with dots. Most
connectors have one-name namespaces, such as a PostgreSQL schema or
Salesforce's `sobjects`, so the schema name is that one name, as in
`pg.public.orders`. A path of several names, such as a Snowflake database and
schema, gives a schema name such as `SALES.PUBLIC`, which SQL writes in
double quotes, as in `sf."SALES.PUBLIC".ORDERS`.

A name containing a dot or a double quote is double-quoted inside the schema
name, as in `"a.b"` or `main."a.b"`, so that two namespaces never share a
schema name.

A table has no `rowid`.

### Columns without an Analytics type

A column whose type the connector does not support, or whose type it could not
read, has no Analytics type
([Unsupported columns](./analytics-types.md#unsupported-columns)). DuckDB
treats it as follows:

- `SELECT *` and `DESCRIBE` leave it out, without an error or a warning.
- Naming it fails with the reason it has no Analytics type.
- The table's comment in `duckdb_tables()` lists such columns with their
  reasons.

A Decimal column with a precision above 38 is treated the same way, because
DuckDB decimals hold at most 38 digits.

### Finding columns that were left out

::: tip Check the table comments
`SELECT *` gives no sign that a column was left out. List the tables of an
attached catalog whose comment names such columns:

```sql
SELECT schema_name, table_name, comment
FROM duckdb_tables()
WHERE database_name = 'pg'
  AND comment LIKE 'Columns without an Analytics type:%';
```

The comment reads, for example,
`Columns without an Analytics type: area (geometry has no Analytics type)`.
:::

### What the catalog carries

The extension builds each DuckDB table from the connector's
[table metadata](./glossary.md#table-metadata), but uses only part of it: the
columns, their DuckDB types, and NOT NULL on each column that is not
nullable. It carries nothing more from the source:

- No table or column comments from the source. A table's comment is set only
  to list its columns without an Analytics type.
- No primary keys, unique constraints, or foreign keys. The table metadata
  holds them, but the extension does not create keys in DuckDB.
- No [source metadata](./source-metadata.md). Today it is available through
  the C API of the connector API library
  ([Getting source metadata today](./source-metadata.md#getting-source-metadata-today)).

### Name resolution

Schema and table names resolve as DuckDB identifiers do: an exact match, or
else the one name that differs only in case.

DuckDB's listings, such as `information_schema`, show only the namespaces and
tables the connector could read. When you name one it could not read, the
query fails with the connector's reason, not as an object that does not
exist.

## Caching and stale tables

The extension reads namespaces, tables, and their metadata when DuckDB first
looks them up, and keeps them for the life of the attached catalog. Names
found missing are kept the same way.

::: tip Seeing changes in the source
To see tables or columns added or changed at the source, DETACH and ATTACH the
Data Source again.
:::

A table whose shape no longer matches the source is the one exception. When
planning or reading finds this, the connector reports a stale table with the
`does not exist` or `schema mismatch` error kind:

1. The failing query reports the error with that kind.
2. The next query that uses the table reads its metadata again.

## What fails

| Statement | Result |
| --- | --- |
| Writes and DDL | Fail: the catalog is read-only |
| `ANALYZE` and `VACUUM` | Fail, but only after reading the whole table, because DuckDB keeps statistics only for its own tables |
| ATTACH while external access is disabled (`enable_external_access`) | Fails |

Every connector error names its kind, such as `connection`, `authentication`,
`permission denied`, `timeout`, or `data`.

::: details Error kinds
A [retryable](./glossary.md#retryable) error is one where sending the same
request again, unchanged, may succeed. Each kind has a default, in the last
column. A connector can override it for a particular error, such as a host
name that cannot be resolved. For example, the PostgreSQL connector reports
every failed connection as `connection` and not retryable
([PostgreSQL known limitations](../connectors/postgresql.md#known-limitations)).
The DuckDB extension does not retry a failed query and does not show this
flag. To retry, run the query again.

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
| `data-source` | The Data Source could not run the request for another reason | The connector decides from the source's error |
| `internal` | A defect in the connector | No |

:::

## Timeouts

Three DuckDB settings limit how long a request to a Data Source may take, in
milliseconds. The default, 0, sets no limit.

| Setting | Limits | Read when |
| --- | --- | --- |
| `scalardb_analytics_connection_timeout` | Connecting while the Data Source and its sessions open | The Data Source is attached |
| `scalardb_analytics_metadata_timeout` | Each catalog request: namespace and table lists and descriptions | The Data Source is attached |
| `scalardb_analytics_read_timeout` | Each read, from its first row to its end | A scan starts |

```sql
SET scalardb_analytics_read_timeout = 60000;
```

A request over its limit fails with the `timeout` kind.

DuckDB reads a table's metadata when a query first names the table, while it
plans the query, so `scalardb_analytics_metadata_timeout` limits that read.
It does not limit the pushdown requests DuckDB sends while it plans a scan
([The two requests](./pushdown.md#the-two-requests)): the extension passes
those requests no timeout.

::: warning Interrupting a query does not cancel the request
Interrupting a DuckDB query does not cancel a request already sent to the Data
Source. The request ends when the source answers or its limit passes. Connecting
cannot be cancelled at all.
:::

## Type mapping

Each [Analytics type](./analytics-types.md) maps to one DuckDB type. Read
[Analytics types](./analytics-types.md) for what each type and its comparison
rules mean, and [Pushdown](./pushdown.md) for what running a comparison at
the source involves. The columns of the table below:

- **Loss**: what the DuckDB type does not keep.
- **Offered to the connector**: the comparisons the extension may hand to the
  connector, between a column and a constant or between two columns. Whether
  an offered comparison then runs at the source is up to the connector
  ([Pushdown](./pushdown.md)); any other comparison runs in DuckDB.
- **DuckDB's comparison**: how DuckDB compares the mapped type, measured
  against the [Analytics comparison](./analytics-types.md#comparison-rules).

| Analytics type | DuckDB type | Loss | Offered to the connector | DuckDB's comparison |
| --- | --- | --- | --- | --- |
| Boolean | BOOLEAN | None | Equality and ordering | The same |
| Byte, SmallInt, Int, BigInt | TINYINT, SMALLINT, INTEGER, BIGINT | None | Equality and ordering | The same |
| UnsignedByte, UnsignedSmallInt, UnsignedInt, UnsignedBigInt | UTINYINT, USMALLINT, UINTEGER, UBIGINT | None | Equality and ordering | The same |
| Float, Double | FLOAT, DOUBLE | None | Equality and ordering | The same: NaN equals NaN and orders after every other value, and -0 equals +0 |
| Decimal(p, s), p ≤ 38, s ≥ 0 | DECIMAL(p, s) | None | Equality and ordering | The same |
| Decimal(p, s), p ≤ 38, s < 0 | DOUBLE | The value becomes an approximate floating-point number[^negative-scale] | None | Compares the approximate numbers |
| Decimal(p, s), p > 38 | Not mapped | Treated as a column without an Analytics type: left out of `SELECT *`, listed in the table comment, and naming it fails with the reason[^wide-decimal] | None | — |
| Text | VARCHAR | None | Equality and ordering | The same without a collation[^collation] |
| Blob | BLOB | None | Equality and ordering | The same |
| Date | DATE | None | Equality and ordering | The same |
| Time | TIME | None | Equality and ordering | The same[^time-24] |
| Timestamp | TIMESTAMP | None | Equality and ordering | The same |
| TimestampTz | TIMESTAMP WITH TIME ZONE | None | Equality and ordering | The same |
| Duration | INTERVAL | INTERVAL arithmetic is not that of a fixed-length duration; the microseconds are kept | None | The same: an INTERVAL of microseconds alone compares by length |
| Interval | INTERVAL | Nanoseconds are truncated to microseconds | None | Normalizes 24 hours to a day and 30 days to a month, so 1 month equals 30 days, and orders intervals |
| Array(T) | LIST of T's type | As T | None | Analytics defines no comparison |
| Map(K, V) | MAP of K's and V's types | As K and V | None | Analytics defines no comparison |
| Struct(...) | STRUCT of the fields' types | As each field | None | Analytics defines no comparison |
| Uuid | UUID | None | Equality | The same equality |
| Json | JSON | None; the text is kept | Equality | The same equality: the text is compared |
| Enum | ENUM of the members | None | Equality, also with a string constant[^enum-string] | The same equality |
| Year | SMALLINT | The meaning of a year | Equality | The same equality |
| TimeWithTimeZone | VARCHAR | The time-of-day meaning; the text is kept[^timetz] | Equality | The same equality: the text compares time and zone |

DuckDB also orders values of types for which Analytics defines no ordering,
such as Enum members by declaration. Those comparisons are not offered and
run in DuckDB.

::: info Storage that may change
The Uuid and TimeWithTimeZone rows depend on how those types are stored in
Arrow, which may still change.
:::

[^negative-scale]: DuckDB has no negative scale. Inside an Array, Map, or
    Struct such a decimal is not mapped, and a table with such a column cannot
    be queried.
[^wide-decimal]: DuckDB decimals hold at most 38 digits.
[^collation]: A collated comparison binds through a collation function, which
    is not offered.
[^time-24]: DuckDB also holds `24:00:00`, which a Time cannot, so a comparison
    with that constant is not offered.
[^enum-string]: DuckDB binds an Enum column compared with a string as the
    column cast to VARCHAR. That comparison is offered as Enum equality when
    the string is a member, and not offered otherwise.
[^timetz]: DuckDB's TIMETZ compares instants, not time and zone, so the value
    is kept as text.
