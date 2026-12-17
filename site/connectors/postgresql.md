# PostgreSQL

The PostgreSQL connector reads tables, views, and other relations of a
PostgreSQL database through the Apache Arrow ADBC PostgreSQL driver. It reads
PostgreSQL's own catalog for
[table metadata](../guide/glossary.md#table-metadata) and declared meaning,
and runs filters at PostgreSQL when PostgreSQL evaluates them with the same
meaning.

## Connecting

The ATTACH name is `postgresql`.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `host` | String | Yes | No | — | Host name or address of the PostgreSQL server |
| `port` | Integer | No | No | `5432` | TCP port of the PostgreSQL server |
| `database` | String | Yes | No | — | Database to connect to |
| `user` | String | Yes | No | — | Role to connect as |
| `password` | String | No | Yes | — | Password of the role |
| `sslmode` | String | No | No | `prefer` | libpq SSL mode: `disable`, `allow`, `prefer`, `require`, `verify-ca`, or `verify-full` |
| `search_path` | String | No | No | The server's setting for the role and database | Schema search path of the sessions, such as `sales, public`; it decides how type names are spelled (see [Types](#types)) |

A value must have the option's type: DuckDB accepts `port 5432` and rejects
`port '5432'`.

```sql
ATTACH 'postgresql' AS pg (TYPE scalardb_analytics_connectors,
    host '127.0.0.1', port 5432, database 'postgres', user 'postgres', password '...');
SELECT * FROM pg.public.orders WHERE id = 1;
```

The schemas of the attached catalog are PostgreSQL's schemas.

::: tip Keep the password out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

::: info Session settings the connector fixes
Every session runs with `TimeZone=UTC`, `client_encoding=UTF8`, and
`standard_conforming_strings=on`.
:::

## Requirements

The package includes the PostgreSQL driver, so there is nothing to install.
The connector is in the packages of every platform.

| Dependency | License | Included in the package | Tested version |
| --- | --- | --- | --- |
| Apache Arrow ADBC PostgreSQL driver | Apache-2.0 | Yes | 1.13.0 |

The connector accepts driver versions from 1.13.0 up to, but excluding,
1.14.0.[^driver]

[^driver]: This matters only when `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`
    points the DuckDB extension at another driver directory.

## Types

The source type of a column is the type PostgreSQL prints for it, such as
`character varying(10)` or `timestamp with time zone`. The last column lists
the comparisons between two values of the type that PostgreSQL evaluates; a
dash means the query engine evaluates them after the read.

| PostgreSQL type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `boolean` | `Boolean` | Equality and ordering |
| `smallint`, `integer`, `bigint` | `SmallInt`, `Int`, `BigInt` | Equality and ordering |
| `real`, `double precision` | `Float`, `Double` | — |
| `numeric(p,s)` | `Decimal(p, s)` when p is at most 76 | Equality and ordering |
| `text`, `character varying(n)` | `Text` | Equality and inequality on a column with a deterministic collation[^deterministic], with a constant without NUL[^nul] or with a column of the same collation |
| `character(n)` | `Text` | — |
| `bytea` | `Blob` | — |
| `date` | `Date` | Equality and ordering, with a constant from 4713 BC to 5874897 AD |
| `time without time zone` | `Time` | Equality and ordering |
| `timestamp without time zone` | `Timestamp` | Equality and ordering, with a constant from 4713 BC |
| `timestamp with time zone` | `TimestampTz` | Equality and ordering, with a constant from 4713 BC |
| `interval` | `Interval` | — |
| `uuid` | `Uuid` | Every comparison, with a constant in canonical form |
| `json`, `jsonb` | `Json` | — |
| User-defined enum | `Enum` | — |
| `time with time zone` | `TimeWithTimeZone` | — |
| Domain over one of the types above | As its base type | As its base type |

[^deterministic]: A collation under which strings are equal only when their
    bytes are equal, so PostgreSQL's equality is the Analytics equality.
[^nul]: The character with code 0. PostgreSQL text cannot hold it, so a
    comparison with a constant that contains it runs in the query engine.

A domain keeps its own name as the source type. A user-defined type, such as
an enum or a domain, is qualified with its schema unless the schema is on
the `search_path`.

::: details How PostgreSQL compares differently from the Analytics types
A comparison that PostgreSQL evaluates with a different meaning runs in the
query engine instead.

| PostgreSQL type | PostgreSQL's comparison |
| --- | --- |
| `real`, `double precision` | The same: NaN equals NaN and orders after every other value, and -0 equals +0 |
| `text`, `character varying(n)` | Equality is the same under a deterministic collation, where equal strings are byte-equal; ordering follows the collation |
| `character(n)` | Ignores trailing spaces |
| `interval` | Normalizes 24 hours to a day and 30 days to a month, so 1 month equals 30 days, and orders intervals |
| `uuid` | Compares values, accepting spellings other than the canonical one |
| `json`, `jsonb` | `json` has no equality; `jsonb` compares parsed values |
| User-defined enum | The same equality; also orders members by declaration |
| `time with time zone` | The same equality |
| Every other type | The same |

Some comparisons agree with the Analytics comparison but are not yet
evaluated at PostgreSQL, so they run in the query engine: floating-point and
`bytea` comparisons, and text ordering under the `C` collation when
`server_encoding` is `UTF8`.
:::

### Not mapped

A type the table above does not list is not mapped. Among them:

- **Arrays.** PostgreSQL's catalog does not enforce an array's number of
  dimensions, so the nesting depth cannot be determined from the schema.
- **`numeric` without a precision**, and `numeric` with a precision above
  76.

::: warning Left out of `SELECT *` without notice
In DuckDB, a column of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

These values cannot be carried exactly, and a read that returns one fails
with a `data` error:

- `numeric` `NaN` and infinities;
- `time` `24:00:00`;
- `date`, `timestamp`, and `timestamp with time zone` `infinity` and
  `-infinity`;
- timestamps beyond the range of microsecond timestamps, such as
  `294276-12-31 23:59:59.999999`, and any value before 4714-11-24 BC.[^early]

[^early]: The driver returns values below PostgreSQL's earliest date as wrong
    values, so the connector rejects them.

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
PostgreSQL can exclude the row before it is returned, so the query succeeds. When
the filter stays in the query engine, the row is read first, so the same query
fails. See [Pushdown](#pushdown) for which filters run at PostgreSQL.
:::

## Source metadata

For each table, the connector returns what PostgreSQL's catalog declares
about it ([Source metadata](../guide/source-metadata.md)). Each field of the
document is described in the JSON Schema the connector publishes, which the
C API's `static_information` returns
([Getting source metadata today](../guide/source-metadata.md#getting-source-metadata-today)).

| What you get | Where it comes from |
| --- | --- |
| Schema, name, and object ID of the table | `pg_class`, `pg_namespace` |
| Kind: table, partitioned table, view, materialized view, or foreign table | `relkind` |
| Table comment | `COMMENT ON TABLE` |
| View definition, for views and materialized views | `pg_get_viewdef` |
| Primary key, unique keys, foreign keys, and CHECK constraints | `pg_constraint`, and unique indexes that back no constraint, from `pg_index` |
| Each column's name, position, declared type, and comment | `pg_attribute`, `format_type`, `COMMENT ON COLUMN` |
| Each column's own `NOT NULL`, and whether it is validated | `attnotnull`, and on PostgreSQL 18 its `pg_constraint` row |
| How a column is filled: a default, an identity column, or a generated column, with its expression | `attidentity`, `attgenerated`, `pg_attrdef` |
| Each type the columns use, once: base types, arrays and their element types, domains with their base type, `NOT NULL`, and CHECK constraints, enums with their labels, and composite, range, and multirange types | `pg_type`, `pg_enum` |
| Comments on types that users or extensions created | `COMMENT ON TYPE` or `COMMENT ON DOMAIN` |

Expressions, view definitions, and type names appear as PostgreSQL prints
them, qualified when they are off the `search_path`. Statistics, owners,
privileges, and row security policies are not read.

A column is not nullable when its own `NOT NULL` is validated, or when a
domain its type resolves through is `NOT NULL`. CHECK constraints do not
change nullability. No connection option changes this.

::: info `not_null` is the column's own NOT NULL
A column's `not_null` records only the `NOT NULL` declared on the column
itself. A domain's `NOT NULL` is recorded on the domain, in `types`, and the
connector derives the column's nullability from both. In the full example
below, `quantity` has `"not_null": null`, yet it is not nullable, because its
domain `small_positive` is `"not_null": true`.
:::

For example, a generated column `doubled integer GENERATED ALWAYS AS (amount * 2) STORED`
appears as:

```json
{
  "name": "doubled",
  "attnum": 5,
  "not_null": null,
  "data_source_type": "integer",
  "type": "integer",
  "typmod": -1,
  "comment": null,
  "value_source": { "kind": "generated", "storage": "stored", "expression": "(amount * 2)" }
}
```

::: details Full example: a table and its source metadata
This table in schema `metadata_test`:

```sql
CREATE DOMAIN positive AS integer CHECK (VALUE > 0);
CREATE DOMAIN small_positive AS positive NOT NULL CONSTRAINT below_hundred CHECK (VALUE < 100);
COMMENT ON DOMAIN small_positive IS 'A positive number below 100';
CREATE TABLE filled (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  parent_id bigint CONSTRAINT filled_parent_fkey REFERENCES parent (id),
  quantity small_positive,
  amount integer CONSTRAINT amount_non_negative CHECK (amount >= 0),
  doubled integer GENERATED ALWAYS AS (amount * 2) STORED,
  created_at timestamptz DEFAULT now(),
  CONSTRAINT filled_parent_created_key UNIQUE (parent_id, created_at)
);
COMMENT ON TABLE filled IS 'Order lines';
COMMENT ON COLUMN filled.quantity IS 'Units ordered';
```

has this source metadata on PostgreSQL 18.6, read with the server's default
`search_path`. The `oid` differs per database.

```json
{
  "namespace": "metadata_test",
  "name": "filled",
  "oid": "25581",
  "kind": "table",
  "comment": "Order lines",
  "definition": null,
  "columns": [
    {
      "name": "id",
      "attnum": 1,
      "not_null": { "validated": true },
      "data_source_type": "bigint",
      "type": "bigint",
      "typmod": -1,
      "comment": null,
      "value_source": { "kind": "identity", "generation": "always" }
    },
    {
      "name": "parent_id",
      "attnum": 2,
      "not_null": null,
      "data_source_type": "bigint",
      "type": "bigint",
      "typmod": -1,
      "comment": null,
      "value_source": null
    },
    {
      "name": "quantity",
      "attnum": 3,
      "not_null": null,
      "data_source_type": "metadata_test.small_positive",
      "type": "metadata_test.small_positive",
      "typmod": -1,
      "comment": "Units ordered",
      "value_source": null
    },
    {
      "name": "amount",
      "attnum": 4,
      "not_null": null,
      "data_source_type": "integer",
      "type": "integer",
      "typmod": -1,
      "comment": null,
      "value_source": null
    },
    {
      "name": "doubled",
      "attnum": 5,
      "not_null": null,
      "data_source_type": "integer",
      "type": "integer",
      "typmod": -1,
      "comment": null,
      "value_source": { "kind": "generated", "storage": "stored", "expression": "(amount * 2)" }
    },
    {
      "name": "created_at",
      "attnum": 6,
      "not_null": null,
      "data_source_type": "timestamp with time zone",
      "type": "timestamp with time zone",
      "typmod": -1,
      "comment": null,
      "value_source": { "kind": "default", "expression": "now()" }
    }
  ],
  "types": [
    { "name": "bigint", "schema": "pg_catalog", "typname": "int8", "comment": null, "kind": "base" },
    { "name": "integer", "schema": "pg_catalog", "typname": "int4", "comment": null, "kind": "base" },
    {
      "name": "metadata_test.positive",
      "schema": "metadata_test",
      "typname": "positive",
      "comment": null,
      "kind": "domain",
      "base": "integer",
      "typmod": -1,
      "not_null": false,
      "checks": [{ "name": "positive_check", "expression": "(VALUE > 0)", "validated": true }]
    },
    {
      "name": "metadata_test.small_positive",
      "schema": "metadata_test",
      "typname": "small_positive",
      "comment": "A positive number below 100",
      "kind": "domain",
      "base": "metadata_test.positive",
      "typmod": -1,
      "not_null": true,
      "checks": [{ "name": "below_hundred", "expression": "((VALUE)::integer < 100)", "validated": true }]
    },
    { "name": "timestamp with time zone", "schema": "pg_catalog", "typname": "timestamptz", "comment": null, "kind": "base" }
  ],
  "primary_key": { "name": "filled_pkey", "columns": ["id"] },
  "unique_keys": [
    {
      "name": "filled_parent_created_key",
      "kind": "constraint",
      "keys": [{ "column": "parent_id" }, { "column": "created_at" }],
      "condition": null
    }
  ],
  "foreign_keys": [
    {
      "name": "filled_parent_fkey",
      "columns": ["parent_id"],
      "referenced": { "namespace": "metadata_test", "table": "parent", "columns": ["id"] },
      "enforced": true,
      "validated": true
    }
  ],
  "checks": [
    { "name": "amount_non_negative", "expression": "(amount >= 0)", "enforced": true, "validated": true }
  ]
}
```
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
retrieved source metadata.
:::

## Pushdown

| Work | Runs at PostgreSQL when |
| --- | --- |
| Filter | It combines comparisons and null tests with AND, OR, and NOT, and every comparison is between columns and constants of one type and is evaluated at the source by the [type mapping](#types). The whole filter moves, or none of it does. |
| Column selection | It selects plain columns, and no filter stays in the query engine below it |

Work that does not run at PostgreSQL runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

These come from the driver and are not yet handled by the connector:

- An `interval` whose time part does not fit in nanoseconds fails the read
  with a `data-source` error rather than a `data` error.
- A failed authentication is reported as a `connection` error rather than an
  `authentication` error. The driver reports a rejected credential, an
  unreachable server, and a connection that breaks during a request alike.
  The `connection` kind is retryable by default
  ([Error kinds](../guide/duckdb.md#what-fails)), but because a rejected
  credential cannot succeed on retry, this connector reports all of them as
  not retryable, including a transient network failure.

This comes from the Rust ADBC driver manager
([apache/arrow-adbc#4984](https://github.com/apache/arrow-adbc/issues/4984)):

- When the server terminates a connection during a read, the read fails with
  a `data-source` error rather than a `connection` error. The session stays
  usable until its next request fails.

## Tested versions

| How it was tested | PostgreSQL | ADBC driver | Platform |
| --- | --- | --- | --- |
| By the connector's test suite, against a PostgreSQL container | 18.6 | 1.13.0 | macOS arm64 |
| By querying through the packaged DuckDB extension, with the packaged driver, against a `postgres:18` container | 18 | 1.13.0 | Linux amd64, Linux arm64, macOS arm64 |

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/postgresql/README.md).
