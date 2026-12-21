# Snowflake

The Snowflake connector reads the tables and views of a Snowflake account
through a virtual warehouse, with the ADBC Driver Foundry Snowflake driver.
It reads each database's `INFORMATION_SCHEMA`, and `SHOW ... KEYS` for keys,
for [table metadata](../guide/glossary.md#table-metadata) and declared
meaning, and runs filters at Snowflake when Snowflake evaluates them with the
same meaning.

::: warning Metadata requests run on the warehouse
Listing tables, reading table metadata, and planning a query run
`INFORMATION_SCHEMA` queries on the warehouse, as reads do. A suspended
warehouse resumes for the first query, which takes seconds and bills at
least 60 seconds of credits for each resume, and then runs, and bills, until
it suspends after its auto-suspend time. The list of databases and the key
listings use `SHOW` commands, which need no warehouse.
:::

## Before you start

| For | You need |
| --- | --- |
| Every authentication | A user, a virtual warehouse its role may use, and privileges on the tables to read |
| `password` | The user's password |
| `token` | A programmatic access token of the user |
| `private_key` | An RSA key pair whose public key is assigned to the user, with the private key unencrypted in PKCS #8 PEM |

The client must reach both `<account>.snowflakecomputing.com` and the
account's cloud storage, such as Amazon S3, Azure Blob Storage, or Google
Cloud Storage: the driver downloads larger results from presigned cloud
storage URLs.

## Connecting

The ATTACH name is `snowflake`. Give exactly one of `password`, `token`, and
`private_key`.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `account` | String | Yes | No | — | Account identifier, such as `myorg-myaccount`, or a legacy locator with its region, such as `xy12345.us-east-2.aws`, without `.snowflakecomputing.com` |
| `user` | String | Yes | No | — | Login name of the user |
| `password` | String | One of three | Yes | — | Password of the user, for Snowflake authentication |
| `token` | String | One of three | Yes | — | Programmatic access token of the user |
| `private_key` | String | One of three | Yes | — | Private key for key-pair authentication: an unencrypted PKCS #8 RSA key in PEM, beginning with `-----BEGIN PRIVATE KEY-----`, including its line breaks |
| `warehouse` | String | No | No | The user's default warehouse | Virtual warehouse that runs the connector's queries |
| `role` | String | No | No | The user's default role | Role of the session |
| `database` | String | No | No | — | Database that the schema and table lists are limited to, as Snowflake stores its name; without it, every database the role can see is listed |

`account` may contain only letters, digits, `-`, `_`, and `.`, and a host
name ending in `.snowflakecomputing.com` fails with `invalid settings`, as do
an empty `user`, `warehouse`, `role`, or `database`, and more or fewer than
one credential.

```sql
ATTACH 'snowflake' AS sf (TYPE scalardb_analytics_connectors,
    account 'myorg-myaccount', user 'ANALYST', password '...',
    warehouse 'ANALYTICS_WH', database 'SALES');
SELECT * FROM sf."SALES.PUBLIC".ORDERS WHERE ID = 1;
```

Each schema of the attached catalog is a Snowflake database and schema,
named by both joined with a dot, such as `SALES.PUBLIC`. Because the name
contains a dot, write it in double quotes in SQL, as in
`sf."SALES.PUBLIC".ORDERS`
([Schemas and tables](../guide/duckdb.md#schemas-and-tables)).

Names are compared exactly as Snowflake stores them. A name created without
quotes is stored in upper case, so `database 'sales'` lists nothing for the
database `SALES`.

::: tip Keep credentials out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

### Authentication

| Option | Signs in with |
| --- | --- |
| `password` | A password, as Snowflake authentication |
| `token` | A programmatic access token |
| `private_key` | Key-pair authentication |

Snowflake recommends key-pair authentication for service users and is
phasing out sign-ins with a password alone. OAuth, SSO, workload identity
federation, and multi-factor authentication are not offered.

`private_key` must be an RSA key. An encrypted key, a PKCS #1 key that begins
with `-----BEGIN RSA PRIVATE KEY-----`, or a key of another algorithm fails
with `invalid settings`; decrypt or convert the key before passing it. An RSA
key the driver still cannot read fails with `invalid settings` when the
Data Source opens.

::: tip Writing the line breaks of `private_key`
- In an ATTACH or `CREATE SECRET` string literal, write the PEM text with its
  line breaks as they are.
- In a [definitions file](../guide/duckdb.md#attach-from-a-definitions-file),
  write each line break as `\n`, because a JSON string cannot contain one.
:::

### Warehouse and role

Without `warehouse` and `role`, the user's default warehouse and role apply.
A warehouse is needed in practice: without one, every query fails with error
606, `No active warehouse selected`, reported as `invalid settings`. A
`warehouse` that does not exist or that the role may not use fails opening a
session with `invalid settings`, and a `role` not granted to the user with
`permission denied`.

::: info Session settings the connector fixes
Every session runs
`ALTER SESSION SET TIMEZONE = 'UTC', QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE, ABORT_DETACHED_QUERY = TRUE`
when it opens. `TIMEZONE` makes `TIMESTAMP_LTZ` values arrive labeled UTC,
without changing their instants. `QUOTED_IDENTIFIERS_IGNORE_CASE` keeps the
case of the quoted names the connector sends, even in an account that sets
the parameter to `TRUE`. `ABORT_DETACHED_QUERY` makes Snowflake stop a query
whose client is gone. The filters the connector sends depend on none of
them.
:::

::: info Connection timeout, proxies, and platform detection
`scalardb_analytics_connection_timeout`
([Timeouts](../guide/duckdb.md#timeouts)) limits logging in, retries
included. It does not limit a server that accepts the connection and never
answers: each request then waits up to 15 minutes before it fails.

The driver's requests honor `HTTPS_PROXY`, `HTTP_PROXY`, and `NO_PROXY`, read
once, when the driver loads. On its first login in a process, the driver
probes the metadata endpoints of AWS, Azure, and Google Cloud, such as
`169.254.169.254`, for 200 milliseconds to report the platform it runs on.
Set `SNOWFLAKE_DISABLE_PLATFORM_DETECTION=true` in the environment before the
library loads to turn this off.
:::

::: details How Snowflake errors are reported
A retryable error is one where sending the same request again, unchanged,
may succeed. The DuckDB extension does not retry a failed query.

| Snowflake error | Reported as |
| --- | --- |
| A rejected login (SQLSTATE `08004`), such as a wrong password, an invalid key or token, or a locked or disabled user | `authentication` |
| A role not granted to the user (390189) | `permission denied` |
| A warehouse that does not exist or is not authorized (390201), no active warehouse (606) | `invalid settings` |
| An object that does not exist or is not authorized (2003) | `not found` |
| Insufficient privileges (3001) | `permission denied` |
| HTTP 502, 503, or 504 while logging in, or requests the driver stopped retrying after HTTP 429 or 503 | `resource`, retryable |
| Requests the driver stopped retrying after another HTTP status | `data-source`, retryable |
| A request that failed without a response, such as one whose connection broke | `connection`, retryable |

Other errors, such as a warehouse suspended by a resource monitor, are
classified by their SQLSTATE. A syntax error's message loses its text after
`syntax error`, because Snowflake quotes the statement there.
:::

## Requirements

The package includes the Snowflake driver, so there is nothing to install.
The connector is in the packages of every platform.

| Dependency | License | Included in the package | Tested version |
| --- | --- | --- | --- |
| ADBC Driver Foundry Driver for Snowflake | Apache-2.0 | Yes | None yet ([Tested versions](#tested-versions)) |

The package carries driver 1.16.0. The connector accepts driver versions from
1.16.0 up to, but excluding, 1.17.0.[^driver]

[^driver]: This matters only when `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`
    points the DuckDB extension at another driver directory.

::: info Licenses inside the driver
The driver is one self-contained library built with gosnowflake. Its bundled
license file lists the licenses of what it contains, all permissive.
:::

## Types

The source type of a column is its `DATA_TYPE` in
`INFORMATION_SCHEMA.COLUMNS` with its parameters and collation, such as
`NUMBER(38,0)`, `TEXT(16777216) COLLATE 'en-ci'`, or `TIMESTAMP_NTZ(9)`.
Snowflake has resolved aliases there: `INT` and the other integer types are
`NUMBER(38,0)`, `VARCHAR`, `STRING`, and `CHAR` are `TEXT`, `DOUBLE` and
`REAL` are `FLOAT`, and `DATETIME` is `TIMESTAMP_NTZ`.

The last column lists the comparisons between two values of the type that
Snowflake evaluates; a dash means the query engine evaluates them after the
read.

| Snowflake type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `NUMBER(p,s)`, including the integer types | `Decimal(p, s)` | Equality and ordering |
| `FLOAT` | `Double` | Equality and ordering |
| `TEXT` without a collation, including `CHAR(n)` | `Text` | Equality and ordering on a column of a table, with a constant or with another such column[^tables] |
| `TEXT` with a collation | `Text` | — |
| `BINARY` | `Blob` | — |
| `BOOLEAN` | `Boolean` | Equality and ordering |
| `DATE` | `Date` | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31 |
| `TIME(p)`, for p 0, 3, 6, or 9 | `Time` | — |
| `TIMESTAMP_NTZ(p)` | `Timestamp` | Equality and ordering, with a constant in years 1 to 9999 |
| `TIMESTAMP_LTZ(p)` | `TimestampTz`: the instant | Equality and ordering, with a constant in years 1 to 9999 |
| `TIMESTAMP_TZ(p)` | `TimestampTz`: the instant; the offset is lost | Equality and ordering, with a constant in years 1 to 9999 |

[^tables]: A table whose `TABLE_TYPE` is `BASE TABLE` or `EVENT TABLE`.
    A view takes its columns' collations from its query, which
    `INFORMATION_SCHEMA` is not known to report, so text comparisons on
    views, materialized views, and external tables run in the query engine.

`NUMBER(p,0)` stays a decimal, so an integer column is `Decimal(38, 0)`.
Every precision of `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, and `TIMESTAMP_TZ` maps,
including the default, 9, although Analytics timestamps hold microseconds;
see [Values that are errors](#values-that-are-errors).

::: details How Snowflake compares differently from the Analytics types
A comparison that Snowflake evaluates with a different meaning runs in the
query engine instead.

| Snowflake type | Snowflake's comparison |
| --- | --- |
| `FLOAT` | The same: NaN equals NaN and is larger than any other value, and -0 equals 0 |
| `TEXT` without a collation | The same: by UTF-8 bytes, with trailing spaces counted; `CHAR` values are not padded |
| `TEXT` with a collation | Every collation specification folds case or accents, ignores trailing spaces (`rtrim`), or orders by locale |
| `TIMESTAMP_LTZ`, `TIMESTAMP_TZ` | The same: by instant |
| Every other type | The same |

`BINARY` and `TIME` comparisons agree with the Analytics comparison but are
not yet evaluated at Snowflake, so they run in the query engine.

This is the connector's understanding of Snowflake's behavior, from its
documentation; the connector has not yet run against an account
([Known limitations](#known-limitations)).
:::

### Not mapped

- `VARIANT`, `OBJECT`, and `ARRAY`, which the driver returns as JSON text
  that is not canonical, and the structured `ARRAY(T)`, `OBJECT(...)`, and
  `MAP(K, V)`, which it also returns as JSON text;
- `GEOGRAPHY`, `GEOMETRY`, `VECTOR`, `FILE`, `DECFLOAT`, `UUID`, and every
  type the table above does not list;
- `TIME(p)` for p 1, 2, 4, 5, 7, or 8, which is unsupported with the reason
  "mapping not implemented": the driver would misread its values, so that
  `TIME(7)` values would arrive ten times too large.

::: warning Left out of `SELECT *` without notice
In DuckDB, a column of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

These values cannot be carried exactly, and a read that returns one fails:

- a time or timestamp whose digits below a microsecond are not zero, which
  a column of precision 7 to 9 can hold, with a `data` error;
- a timestamp of precision 7 to 9 outside 1677-09-21 to 2262-04-11, the
  range the driver reads in nanoseconds, with a `data-source` error.[^range]

[^range]: The driver rejects this value while the result is read, and its
    error reaches the connector as text alone, so the read fails with a
    `data-source` error rather than a `data` error.

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
Snowflake can exclude the row before it is returned, so the query succeeds.
When the filter stays in the query engine, the row is read first, so the same
query fails. See [Pushdown](#pushdown) for which filters run at Snowflake.
:::

## Source metadata

For each table, the connector returns what Snowflake shows the session's
role about it ([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| Database, schema, name, table type, and comment of the table, and whether it is transient, dynamic, Iceberg, or hybrid | `INFORMATION_SCHEMA.TABLES` |
| Each column's name, position, nullability, data type, precision, scale, length, collation, and comment | `INFORMATION_SCHEMA.COLUMNS` |
| Primary key and unique keys, with their `RELY` property | `SHOW PRIMARY KEYS IN SCHEMA`, `SHOW UNIQUE KEYS IN SCHEMA` |
| Foreign keys, with their `RELY` property | `SHOW IMPORTED KEYS IN SCHEMA` |

Owners, creation and alteration times, row counts, sizes, view definitions,
and clustering keys are not read. `INFORMATION_SCHEMA` offers no identifiers
for tables or columns.

The [table metadata](../guide/glossary.md#table-metadata) derives from the
source metadata:

- The kind follows `TABLE_TYPE`: a `BASE TABLE` or an `EVENT TABLE` is a
  table, an `EXTERNAL TABLE` an external table, and a `VIEW`, secure ones
  too, a view. A dynamic table is the kind `DYNAMIC TABLE`, since Snowflake
  maintains its rows from its query, and any other type, such as
  `MATERIALIZED VIEW`, is another kind under its own name. Transient,
  Iceberg, and hybrid tables are tables.
- A column's position is `ordinal_position`, and its nullability is
  `nullable`; Snowflake enforces `NOT NULL`.
- Snowflake enforces primary, unique, and foreign keys only on hybrid
  tables, so they are enforced there and not enforced on other tables. A
  foreign key whose referenced table and columns `SHOW IMPORTED KEYS` does
  not name leaves the table's constraints unknown.
- `INFORMATION_SCHEMA` shows every column of a table it shows, and masking
  and row access policies change values, not columns, so the table metadata
  is complete.

For example, a column `NOTE VARCHAR(100) COLLATE 'en-ci'` appears as:

```json
{ "name": "NOTE", "ordinal_position": 2, "nullable": true,
  "data_type": "TEXT", "numeric_precision": null, "numeric_scale": null,
  "datetime_precision": null, "character_maximum_length": 100,
  "character_octet_length": null, "collation_name": "en-ci",
  "comment": null }
```

::: details What a role without full privileges sees
- `INFORMATION_SCHEMA` shows only the objects the role holds a privilege
  on, and Snowflake reports an object that does not exist and one the role
  may not see alike, so a requested table it does not show is "not found",
  never "does not exist". A dropped table is "not found" too.
- A table shown to a role without `SELECT` on it has table metadata, and
  reading its rows is "permission denied".
- The lists of schemas and tables hold what the role can see, limited to
  `database` when it is given.
:::

::: details Which databases, schemas, and tables are left out
- The `SNOWFLAKE` database, Snowflake's own;
- every database's `INFORMATION_SCHEMA` schema;
- temporary tables, which only the session that created them sees.

A table there is "not found". Shared and imported databases, such as
`SNOWFLAKE_SAMPLE_DATA`, are listed.
:::

::: details Full example: a table and its source metadata
The source metadata of a table `SALES.PUBLIC.ORDERS` with the primary key
`ORDERS_PK` on `ID`. It is built from `INFORMATION_SCHEMA` and `SHOW` rows in
the connector's tests, not read from an account.

```json
{
  "database": "SALES",
  "schema": "PUBLIC",
  "name": "ORDERS",
  "table_type": "BASE TABLE",
  "transient": false,
  "dynamic": false,
  "iceberg": false,
  "hybrid": false,
  "comment": "All orders",
  "columns": [
    { "name": "ID", "ordinal_position": 1, "nullable": false,
      "data_type": "NUMBER", "numeric_precision": 38, "numeric_scale": 0,
      "datetime_precision": null, "character_maximum_length": null,
      "character_octet_length": null, "collation_name": null,
      "comment": null },
    { "name": "NOTE", "ordinal_position": 2, "nullable": true,
      "data_type": "TEXT", "numeric_precision": null, "numeric_scale": null,
      "datetime_precision": null, "character_maximum_length": 100,
      "character_octet_length": null, "collation_name": "en-ci",
      "comment": null }
  ],
  "primary_key": { "name": "ORDERS_PK", "columns": ["ID"], "rely": false },
  "unique_keys": [],
  "foreign_keys": []
}
```
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
retrieved source metadata.
:::

## Pushdown

| Work | Runs at Snowflake when |
| --- | --- |
| Filter | It combines comparisons and null tests with AND, OR, and NOT, and every comparison is between columns and constants of one type and is evaluated at the source by the [type mapping](#types). The whole filter moves, or none of it does. |
| Column selection | It selects plain columns, and no filter stays in the query engine below it |

Each constant the connector sends states its type, and dates and timestamps
are sent with an explicit format, so neither the session's input formats nor
its time zone changes a comparison.

Work that does not run at Snowflake runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

The connector has not yet run against an account. Its type mapping, error
handling, and cancellation follow the driver's source and Snowflake's
documentation, and these are not yet verified:

- the Arrow types the driver returns for each Snowflake type, and the
  spellings `INFORMATION_SCHEMA` and `SHOW ... KEYS` return;
- that a text column without a collation compares its UTF-8 bytes, and that
  a column created under a `DEFAULT_DDL_COLLATION` shows that collation in
  `COLLATION_NAME`;
- that Snowflake compares NaN and -0 as it documents;
- the error numbers the connector reads;
- whether an `INFORMATION_SCHEMA` query of a large database fails with
  `Information schema query returned too much data`.

These come from the driver and are not yet handled by the connector:

- Cancelling a read, or its timeout, stops the query at Snowflake only while
  it runs. Snowflake returns no row before a query ends, so a read's first
  batch arrives only once the query has finished; after that, the read ends
  at its next pull, and a pull already waiting for a result download
  completes that batch first.

Reading a table is one `SELECT`, which reads the table as of the statement's
start; external tables have no such guarantee.

## Tested versions

No combination of Snowflake, driver, and platform has been tested yet. The
connector's conformance suite is set to run against an account weekly and
by hand, and not for each pull request. Its unit tests and its tests of the
driver against a local listener need no account.

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/snowflake/README.md).
