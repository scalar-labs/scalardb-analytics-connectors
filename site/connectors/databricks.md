# Databricks

The Databricks connector reads the tables and views of Unity Catalog through
a Databricks SQL warehouse, with the ADBC Driver Foundry Databricks driver.
It reads `system.information_schema` for
[table metadata](../guide/glossary.md#table-metadata) and declared meaning,
and runs filters at Databricks when Databricks evaluates them with the same
meaning. Databricks is the source whatever holds a table's data, such as
Delta files or a federated database, so every table maps by the one
[type mapping](#types).

::: warning Every request runs on the SQL warehouse
Listing schemas and tables, reading table metadata, planning a query, and
reading rows each run SQL on the warehouse. Each of them starts a stopped
warehouse, which takes seconds for a serverless warehouse and minutes for a
classic one, and keeps it running, and billed, until it stops after its
auto-stop time.
:::

## Before you start

| For | You need |
| --- | --- |
| Either authentication | A SQL warehouse, its HTTP path, and a principal that may use the warehouse and holds privileges on the tables to read |
| A personal access token | A personal access token of that principal |
| OAuth machine-to-machine | A service principal, with its OAuth client ID and an OAuth secret |

The client must reach both the workspace and its cloud storage, such as
Amazon S3 or Azure Blob Storage: the driver downloads results from presigned
cloud storage URLs (CloudFetch).

## Connecting

The ATTACH name is `databricks`. Give either `access_token`, or `client_id`
and `client_secret`.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `host` | String | Yes | No | — | Host name of the workspace, without a scheme, port, or path |
| `http_path` | String | Yes | No | — | HTTP path of the SQL warehouse, such as `/sql/1.0/warehouses/<warehouse-id>`; it chooses the warehouse |
| `port` | Integer | No | No | `443` | HTTPS port of the workspace |
| `access_token` | String | Either this or `client_id` and `client_secret` | Yes | — | Personal access token |
| `client_id` | String | With `client_secret` | No | — | OAuth client ID of a service principal, for OAuth machine-to-machine authentication |
| `client_secret` | String | With `client_id` | Yes | — | OAuth secret of the service principal |
| `catalog` | String | No | No | — | Unity Catalog catalog that the schema and table lists are limited to, in lower case; without it, every catalog the principal can see is listed |

A value must have the option's type: DuckDB accepts `port 443` and rejects
`port '443'`. `http_path` must start with `/`, and `catalog` must not be
empty or contain an upper-case letter. `access_token` together with `client_id` or `client_secret`, or
`client_id` without `client_secret` or the reverse, fails with
`invalid settings`.

```sql
ATTACH 'databricks' AS dbx (TYPE scalardb_analytics_connectors,
    host 'example.cloud.databricks.com', http_path '/sql/1.0/warehouses/...',
    access_token '...', catalog 'main');
SELECT * FROM dbx."main.sales".orders WHERE id = 1;
```

Each schema of the attached catalog is a Unity Catalog catalog and schema,
named by both joined with a dot, such as `main.sales`. Because the name
contains a dot, write it in double quotes in SQL, as in
`dbx."main.sales".orders`
([Schemas and tables](../guide/duckdb.md#schemas-and-tables)).

`catalog` is compared exactly with the stored name, without case folding.
Unity Catalog stores catalog names in lower case, so give the name in lower
case: `catalog 'Main'` fails with `invalid settings` instead of listing
nothing.

::: tip Keep credentials out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

### Authentication

`access_token` authenticates with a personal access token. `client_id` and
`client_secret` authenticate as a service principal with OAuth
machine-to-machine authentication, with the scope `all-apis`; the driver
obtains and refreshes the OAuth token. Microsoft Entra ID tokens and
user-to-machine OAuth are not offered.

::: info Session settings the connector fixes
Every session runs `SET TIME ZONE 'UTC'` and `SET ANSI_MODE = true` when it
opens. The time zone fixes how `timestamp` values arrive; ANSI mode makes the
expressions of a view that is read raise errors instead of returning NULL.
The filters the connector sends depend on neither.
:::

::: info Connection timeout and proxies
The driver has no option that limits connecting, so
`scalardb_analytics_connection_timeout`
([Timeouts](../guide/duckdb.md#timeouts)) does not limit opening a session.
The driver gives up connecting after 30 seconds and a TLS handshake after
10, and waits up to 15 minutes for each response. The driver's requests to
the workspace and its CloudFetch downloads honor `HTTPS_PROXY`,
`HTTP_PROXY`, and `NO_PROXY`, read once, at the driver's first request.
:::

::: details How Databricks errors are reported
A retryable error is one where sending the same request again, unchanged,
may succeed. The driver makes no HTTP retries, and the DuckDB extension does
not retry a failed query.

| Databricks error | Reported as |
| --- | --- |
| `UNAUTHENTICATED`, HTTP 401 or 403, or the OAuth token endpoint refusing the client | `authentication` |
| `INSUFFICIENT_PERMISSIONS`, `PERMISSION_DENIED`, SQLSTATE `42501` | `permission denied` |
| `TABLE_OR_VIEW_NOT_FOUND`, `SCHEMA_NOT_FOUND`, `CATALOG_NOT_FOUND`, SQLSTATE `42P01` | `not found` |
| `TEMPORARILY_UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `REQUEST_LIMIT_EXCEEDED` | `resource`, retryable |
| `INTERNAL_ERROR` | `data-source`, retryable |
| A statement the warehouse cancelled when the connector did not, such as one an administrator cancelled | `data-source` |
| A failure while connecting, or an HTTP request to the workspace that failed, such as `503` while the warehouse starts or `404` for an HTTP path that names no warehouse | `connection`, retryable |

A message keeps only its first line, and a syntax error's message loses its
text, because Databricks quotes the statement in both.
:::

## Requirements

The package includes the Databricks driver, so there is nothing to install.
The connector is in the packages of every platform.

| Dependency | License | Included in the package | Tested version |
| --- | --- | --- | --- |
| ADBC Driver Foundry Driver for Databricks | Apache-2.0 | Yes | None yet ([Tested versions](#tested-versions)) |

The package carries driver 0.4.0. The connector accepts driver versions from
0.4.0 up to, but excluding, 0.5.0.[^driver]

[^driver]: This matters only when `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`
    points the DuckDB extension at another driver directory.

::: info Licenses inside the driver
The driver is one self-contained library built with databricks-sql-go. Its
bundled license file lists the licenses of what it contains. All are
permissive except `hashicorp/go-cleanhttp` and `hashicorp/go-retryablehttp`,
which are MPL-2.0; the package's `LICENSES/` states where their source code
is available.
:::

## Types

The source type of a column is its `full_data_type` in
`information_schema.columns`, such as `decimal(10,2)`,
`string collate UTF8_LCASE`, or `array<struct<a:int,b:string>>`. The last
column lists the comparisons between two values of the type that Databricks
evaluates; a dash means the query engine evaluates them after the read.

| Databricks type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `boolean` | `Boolean` | Equality and ordering |
| `tinyint`, `smallint`, `int`, `bigint` | `Byte`, `SmallInt`, `Int`, `BigInt` | Equality and ordering |
| `float`, `double` | `Float`, `Double` | Equality and ordering |
| `decimal(p,s)` | `Decimal(p, s)` | Equality and ordering |
| `string`, `varchar(n)` | `Text` | Equality and ordering on columns under the `UTF8_BINARY` collation, with a constant or with another such column |
| `char(n)` | `Text` | — |
| `binary` | `Blob` | — |
| `date` | `Date` | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31 |
| `timestamp` | `TimestampTz` | Equality and ordering, with a constant in years 1 to 9999 |
| `timestamp_ntz` | `Timestamp` | Equality and ordering, with a constant in years 1 to 9999 |
| `array<T>` | `Array` of T's type, with nullable elements | — |
| `map<K,V>` | `Map` of K's and V's types, with nullable values | — |
| `struct<name:T,...>` | `Struct` of the fields' types, with nullable fields | — |

An array, map, or struct maps only when every type inside it maps. Its
elements, values, and fields are nullable because `full_data_type` does not
state their nullability. `decimal(p,0)` stays a decimal.

`information_schema` has no collation column, so the collation of a string
column is read from its `full_data_type`. A string type that names no
collation is taken as `UTF8_BINARY`, the default collation.

::: details How Databricks compares differently from the Analytics types
A comparison that Databricks evaluates with a different meaning runs in the
query engine instead.

| Databricks type | Databricks' comparison |
| --- | --- |
| `float`, `double` | The same: NaN equals NaN and is larger than any other value, and -0 equals 0 |
| `string`, `varchar(n)` | The same under `UTF8_BINARY`; other collations, such as `UTF8_LCASE`, fold case or accents or ignore trailing spaces |
| `char(n)` | Values are read as written, without padding to `n`; whether Databricks pads them when it compares is not verified |
| `array<T>`, `map<K,V>`, `struct<...>` | Not compared |
| Every other type | The same |

`binary` comparisons agree with the Analytics comparison but are not yet
evaluated at Databricks, so they run in the query engine.
:::

### Not mapped

- Intervals, which only views can have;
- `variant`, whose typed values `Json` would turn into strings;
- `geography`, `geometry`, `void`, and every type the table above does not
  list;
- `timestamp_ntz` with 7 to 9 fractional digits, which is out of the
  mapping's range;
- an array, map, or struct with a type inside it that is not mapped, or
  nested deeper than 64 levels.

::: warning Left out of `SELECT *` without notice
In DuckDB, a column of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

Every Databricks value of a mapped type fits its Analytics type: dates and
timestamps lie in years 1 to 9999, and decimals have at most 38 digits. A
decimal that arrives with more digits than its column's precision fails the
read with a `data` error.

## Source metadata

For each table, the connector returns what Unity Catalog's
`information_schema` shows the principal about it
([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| Catalog, schema, name, table type, data source format, and comment of the table | `information_schema.tables` |
| Each column's name, position, nullability, full data type, and comment | `information_schema.columns` |
| Primary key and foreign keys | `table_constraints`, `key_column_usage`, `referential_constraints` |

Owners, creation and alteration times, storage paths, view definitions, and
Delta CHECK constraints, which live in table properties, are not read.
`information_schema` offers no identifiers for tables or columns.

The [table metadata](../guide/glossary.md#table-metadata) derives from the
source metadata:

- The kind follows `table_type`: `MANAGED` and `MANAGED_SHALLOW_CLONE` are
  tables, `EXTERNAL` and `EXTERNAL_SHALLOW_CLONE` external tables, and
  `VIEW` views. Any other type, such as `MATERIALIZED_VIEW`,
  `STREAMING_TABLE`, or `FOREIGN`, is another kind under its own name.
- A column's position is `ordinal_position`, which counts from 0, plus 1,
  and its nullability is `nullable`.
- Databricks declares primary and foreign keys but never enforces them, so
  they are not enforced. A foreign key whose referenced key the principal
  cannot see leaves the table's constraints unknown.
- Unity Catalog has no column privileges and shows every column of a table
  it shows, so the table metadata is complete.

For example, a column `id bigint NOT NULL COMMENT 'Order number'` appears as:

```json
{ "name": "id", "ordinal_position": 0, "nullable": false,
  "full_data_type": "bigint", "comment": "Order number" }
```

::: details What a principal without full privileges sees
- `information_schema` shows only the objects the principal holds a
  privilege on, so a requested table it does not show is "not found", never
  "does not exist". A dropped table is "not found" too.
- A table shown to a principal without `SELECT` on it has table metadata,
  and reading its rows is "permission denied".
- Unity Catalog stores every name except column names in lower case, so a
  table named with upper-case letters is "not found".
- The lists of schemas and tables hold what the principal can see, limited to
  `catalog` when it is given.
:::

::: details Which catalogs, schemas, and tables are left out
- The `system` catalog;
- every catalog's `information_schema` schema;
- the `hive_metastore` catalog, which `information_schema` does not describe;
- metric views, which a plain `SELECT` cannot read.

A table there is "not found".
:::

::: details Full example: a table and its source metadata
The source metadata of a table `main.sales.orders` with a primary key on `id`
and a foreign key from `customer_id` to `main.crm.customers`. It is built
from `information_schema` rows in the connector's tests, not read from a
workspace.

```json
{
  "catalog": "main",
  "schema": "sales",
  "name": "orders",
  "table_type": "MANAGED",
  "data_source_format": "DELTA",
  "comment": "All orders",
  "columns": [
    { "name": "id", "ordinal_position": 0, "nullable": false,
      "full_data_type": "bigint", "comment": "Order number" },
    { "name": "customer_id", "ordinal_position": 1, "nullable": true,
      "full_data_type": "bigint", "comment": null }
  ],
  "primary_key": { "name": "orders_pk", "columns": ["id"] },
  "foreign_keys": [
    { "name": "orders_customer_fk", "columns": ["customer_id"],
      "referenced": { "catalog": "main", "schema": "crm", "table": "customers",
                      "columns": ["id"] } }
  ]
}
```
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
retrieved source metadata.
:::

## Pushdown

| Work | Runs at Databricks when |
| --- | --- |
| Filter | It combines comparisons and null tests with AND, OR, and NOT, and every comparison is between columns and constants of one type and is evaluated at the source by the [type mapping](#types). The whole filter moves, or none of it does. |
| Column selection | It selects plain columns, and no filter stays in the query engine below it |

Each constant the connector sends states its type, and a `timestamp`
constant its UTC offset, so no session setting changes a comparison.

Work that does not run at Databricks runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)).

## Known limitations

These come from the driver and are not yet handled by the connector:

- Cancelling a read, or its timeout, may not stop it at once. The driver
  stops a statement at the warehouse only while it waits for the statement
  to finish, and it waits with requests that a cancel does not interrupt,
  each of which can wait up to 15 minutes for an answer. A cancel that comes
  while the statement is being sent ends the read, but the statement, if the
  warehouse received it, runs to its end there. Whether the stop works
  against a running statement has not been verified in a workspace.
- A read returns no row before its statement has finished at the warehouse,
  so a read's first batch arrives only once the warehouse has produced the
  whole result.
- A warehouse that accepts only the Statement Execution API, such as a
  real-time warehouse, cannot be read: opening a session fails.
- Whether opening a session waits for a stopped warehouse to start, or the
  workspace answers `503` until it has started, is not verified. A `503`
  fails at once as a retryable `connection` error.

Reading a table is one `SELECT`. A read of a Delta or Iceberg table, one
whose source metadata has the `table_type` `MANAGED` or
`MANAGED_SHALLOW_CLONE` and the `data_source_format` `DELTA` or `ICEBERG`,
sees one snapshot of the table. Nothing is claimed for views, external
tables, and foreign tables, which read other tables or systems, nor for
materialized views and streaming tables.

## Tested versions

No combination of Databricks, driver, and platform is listed as tested yet.
The connector's conformance suite has passed once, run by hand against an
Azure Databricks workspace with driver 0.4.0, and a weekly job now runs it
against that workspace.
Its unit tests and its tests of the driver against a local listener need no
workspace.

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/databricks/README.md).
