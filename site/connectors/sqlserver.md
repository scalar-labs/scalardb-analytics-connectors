# SQL Server

The SQL Server through ODBC connector reads the tables and views of a SQL
Server database through the Microsoft ODBC Driver 18 for SQL Server. It reads
SQL Server's `sys` catalog views for
[table metadata](../guide/glossary.md#table-metadata) and declared meaning,
and runs filters at SQL Server when SQL Server evaluates them with the same
meaning.

::: warning Linux only, with a driver you fetch
The connector is in the Linux packages only. Before using it, fetch the
Microsoft ODBC Driver 18 for SQL Server and accept its license; see
[Requirements](#requirements).
:::

## Connecting

The ATTACH name is `sqlserver-odbc`. The connector authenticates with SQL
Server authentication only.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `server` | String | Yes | No | — | Server to connect to: `host`, `host,port`, or `host\instance` |
| `database` | String | Yes | No | — | Database to connect to |
| `user` | String | Yes | No | — | SQL Server authentication login |
| `password` | String | No | Yes | — | Password of the login |
| `encrypt` | String | No | No | `yes` | Connection encryption: `yes`, `no`, or `strict` |
| `trust_server_certificate` | String | No | No | `no` | Whether the server's certificate is trusted without validation: `yes` or `no` |

```sql
ATTACH 'sqlserver-odbc' AS ss (TYPE scalardb_analytics_connectors,
    server 'db.example.com,1433', database 'shop', user 'analyst', password '...');
SELECT * FROM ss.sales.orders WHERE id = 1;
```

The schemas of the attached catalog are SQL Server's schemas.

::: tip Keep the password out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

SQL Server has no session time zone: `datetimeoffset` values carry their own
offset, and the other date and time types none.

## Requirements

::: warning Accept the Microsoft license and fetch the driver
The Microsoft ODBC Driver 18 for SQL Server has a Microsoft license that does
not allow the package to carry it. Read the license, then fetch the driver
into the package's ODBC driver directory:

```sh
bin/fetch-dependencies license msodbcsql18
bin/fetch-dependencies fetch msodbcsql18 --accept-license
```
:::

The Linux packages carry everything else the driver needs, and the driver
uses those copies whatever the system has.

| Dependency | License | Included in the Linux packages | Package version |
| --- | --- | --- | --- |
| Microsoft ODBC Driver 18 for SQL Server | Microsoft license, not free | Fetched by you | 18.7.1.1 |
| unixODBC, the ODBC driver manager | LGPL-2.1 | Yes | 2.3.14 |
| MIT Kerberos, linked by the driver | MIT | Yes | 1.22.3 |
| OpenSSL 3, for the driver's encryption | Apache-2.0 | Yes | 3.5.9 |

With these versions, querying through the packaged DuckDB extension is tested
against SQL Server 2022.

::: info Why the macOS package leaves it out
On macOS, the driver refers to its driver manager by an absolute Homebrew
path, so it cannot be placed in a package without rewriting it.
:::

## Types

The source type of a column comes from `sys.columns` and `sys.types`. A
system type is spelled with its parameters, such as `nvarchar(50)`,
`varbinary(max)`, `decimal(10,2)`, or `datetime2(7)`; the length of `nchar`
and `nvarchar` is in characters. An alias type is spelled by its name,
qualified with its schema when a user created it, such as `sales.code` or
`sysname`, and maps as the system type it is created from.

The last column lists the comparisons between two values of the type that SQL
Server evaluates; a dash means the query engine evaluates them after the
read.

| SQL Server type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `bit` | `Boolean` | Equality and ordering |
| `tinyint` | `UnsignedByte` | Equality and ordering |
| `smallint`, `int`, `bigint` | `SmallInt`, `Int`, `BigInt` | Equality and ordering |
| `real`, `float` | `Float`, `Double` | — |
| `decimal(p,s)`, `numeric(p,s)` | `Decimal(p, s)` | Equality and ordering, with a constant of at most 38 digits and no negative scale |
| `money`, `smallmoney` | `Decimal(19, 4)`, `Decimal(10, 4)` | Equality and ordering |
| `char(n)`, `varchar(n)`, `nchar(n)`, `nvarchar(n)` | `Text` | — |
| `binary(n)`, `varbinary(n)` | `Blob` | — |
| `timestamp` (`rowversion`) | `Blob` | — |
| `date` | `Date` | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31 |
| `time(p)` | `Time` | Equality and ordering |
| `datetime2(p)` | `Timestamp` | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31 |
| `datetime`, `smalldatetime` | `Timestamp` | — |
| `datetimeoffset(p)` | `TimestampTz`: the instant, without the offset | — |
| `uniqueidentifier` | `Uuid` | Equality and inequality, with a constant in canonical form |

::: details How SQL Server compares differently from the Analytics types
A comparison that SQL Server evaluates with a different meaning runs in the
query engine instead.

| SQL Server type | SQL Server's comparison |
| --- | --- |
| `real`, `float` | The same; SQL Server holds no NaN or infinities |
| `char`, `varchar`, `nchar`, `nvarchar`, and the other text types | Follows the collation, which may ignore case and accents, and ignores trailing spaces; `xml` has no comparison |
| `binary`, `varbinary`, `image` | Ignores trailing zero bytes |
| `datetime`, `smalldatetime` | Compared after conversion to `datetime2` in their exact 1/300-second or one-minute ticks, while `datetime` values are read rounded to the millisecond ([Known limitations](#known-limitations)) |
| `datetimeoffset(p)` | The same: by instant |
| `uniqueidentifier` | The same equality; ordering by SQL Server's own byte order |
| Every other type | The same |

Some comparisons agree with the Analytics comparison but are not yet
evaluated at SQL Server, so they run in the query engine: floating-point,
`timestamp`, and `datetimeoffset` comparisons.
:::

### Not mapped

- `sql_variant`, `hierarchyid`, `geometry`, `geography`, and other CLR types;
- SQL Server 2025's `json` and `vector`.

These types map in principle but are unsupported in this version, with the
reason "mapping not implemented", because the reader takes each value into a
buffer of a fixed length and cannot read values of unbounded length whole:

- `varchar(max)`, `nvarchar(max)`, `text`, `ntext`, and `xml`, which would map
  to `Text`;
- `varbinary(max)` and `image`, which would map to `Blob`.

A column whose alias type the credential has no permission on has no source
type, because SQL Server hides the type; the table metadata is then marked
incomplete, naming the missing type. In DuckDB, incomplete table metadata has no visible effect: the extension treats the table like any other.

::: warning Left out of `SELECT *` without notice
In DuckDB, a column of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

These values cannot be carried exactly, and a read that returns one fails
with a `data` error:

- `time`, `datetime2`, and `datetimeoffset` values whose seventh fractional
  digit, a fraction of a microsecond, is not zero.

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
SQL Server can exclude the row before it is returned, so the query succeeds. When
the filter stays in the query engine, the row is read first, so the same query
fails. See [Pushdown](#pushdown) for which filters run at SQL Server.
:::

## Source metadata

For each table or view, the connector returns what the `sys` catalog views
declare about it ([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| Schema, name, object ID, and kind (table or view) | `sys.objects`, `sys.schemas` |
| Whether the credential may see definitions | `VIEW DEFINITION` permission on the object |
| Table and column comments | The `MS_Description` extended property |
| View definition, for views; `null` for an encrypted view | `sys.sql_modules` |
| Each column's name, ID, nullability, length, precision, and scale | `sys.columns` |
| Each column's type, with its schema, whether a user defined it, and the system type an alias type is created from | `sys.types` |
| How a column is filled: an identity column, a computed column and whether it is persisted, or a default, with its expression | `sys.columns`, `sys.computed_columns`, `sys.default_constraints` |
| Primary key and unique keys, with whether each is enforced and a filtered index's condition | `sys.indexes`, `sys.index_columns` |
| Foreign keys, with whether each is enforced and validated | `sys.foreign_keys`, `sys.foreign_key_columns` |
| CHECK constraints, with whether each is enforced and validated | `sys.check_constraints` |

Expressions and definitions appear as SQL Server stores them, such as
`([amount]*(2))`, at any length. Statistics, owners, permissions, and
non-unique indexes are not read.

A column's [source identifier](../guide/glossary.md#source-identifier), which
matches it across two reads of the table, is its `column_id`. Constraints are missing when
the credential lacks `VIEW DEFINITION` on the table, and when a filtered
unique index's condition, a CHECK expression, or a foreign key's referenced
table is not visible.

For example, a computed column `doubled AS (amount * 2) PERSISTED` appears
as:

```json
{
  "name": "doubled",
  "column_id": 3,
  "nullable": true,
  "type": { "name": "decimal", "schema": "sys", "user_defined": false, "system_type": "decimal" },
  "max_length": 9,
  "precision": 12,
  "scale": 2,
  "comment": null,
  "value_source": { "kind": "computed", "persisted": true, "expression": "([amount]*(2))" }
}
```

::: details What a credential without full permissions sees
SQL Server hides the tables a credential has no permission on. A requested
table that is not found therefore "does not exist" only when the credential
has `VIEW DEFINITION` on the database and none of its principals is denied
`VIEW DEFINITION` or `CONTROL` there; otherwise it is "not found". Lists hold
only the schemas and tables the credential can see.
:::

::: details Full example: a table and its source metadata
This table in schema `sales`:

```sql
CREATE TABLE sales.orders (
  id int IDENTITY(1, 1) NOT NULL CONSTRAINT orders_pkey PRIMARY KEY,
  amount decimal(10, 2) NOT NULL CONSTRAINT orders_amount_default DEFAULT (0)
    CONSTRAINT orders_amount_check CHECK (amount >= 0),
  doubled AS (amount * 2) PERSISTED
);
EXEC sp_addextendedproperty N'MS_Description', N'Orders',
  N'SCHEMA', N'sales', N'TABLE', N'orders';
```

has this source metadata on SQL Server 2022. The `object_id` differs per
database.

```json
{
  "namespace": "sales",
  "name": "orders",
  "object_id": 901578250,
  "kind": "table",
  "definition_visible": true,
  "comment": "Orders",
  "definition": null,
  "columns": [
    {
      "name": "id",
      "column_id": 1,
      "nullable": false,
      "type": { "name": "int", "schema": "sys", "user_defined": false, "system_type": "int" },
      "max_length": 4,
      "precision": 10,
      "scale": 0,
      "comment": null,
      "value_source": { "kind": "identity" }
    },
    {
      "name": "amount",
      "column_id": 2,
      "nullable": false,
      "type": { "name": "decimal", "schema": "sys", "user_defined": false, "system_type": "decimal" },
      "max_length": 9,
      "precision": 10,
      "scale": 2,
      "comment": null,
      "value_source": { "kind": "default", "expression": "((0))" }
    },
    {
      "name": "doubled",
      "column_id": 3,
      "nullable": true,
      "type": { "name": "decimal", "schema": "sys", "user_defined": false, "system_type": "decimal" },
      "max_length": 9,
      "precision": 12,
      "scale": 2,
      "comment": null,
      "value_source": { "kind": "computed", "persisted": true, "expression": "([amount]*(2))" }
    }
  ],
  "primary_key": { "name": "orders_pkey", "columns": ["id"], "enforced": true },
  "unique_keys": [],
  "foreign_keys": [],
  "checks": [
    { "name": "orders_amount_check", "expression": "([amount]>=(0))", "enforced": true, "validated": true }
  ]
}
```
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
retrieved source metadata.
:::

## Pushdown

| Work | Runs at SQL Server when |
| --- | --- |
| Filter | It combines comparisons and null tests with AND, OR, and NOT, and every comparison is between columns and constants of one type and is evaluated at the source by the [type mapping](#types). A Boolean column or constant is never sent as a condition by itself, because SQL Server has no Boolean expressions. The whole filter moves, or none of it does. |
| Column selection | It selects plain columns, and no filter stays in the query engine below it |

Work that does not run at SQL Server runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

These come from the ODBC driver and the reader, and are not yet handled by
the connector:

- A `datetime` value is a whole number of 1/300-second ticks, so most values
  ending in .003 or .007 seconds have no exact microsecond value and should be
  `data` errors. The driver returns them rounded to the millisecond, and the
  connector returns that rounded value.
- An `nchar` or `nvarchar` value holding an unpaired surrogate, which
  non-`_SC` collations allow, should be a `data` error. The connector returns
  the text with U+FFFD in its place.

::: warning Certificate verification on some Linux distributions
The OpenSSL in the Linux packages looks for trusted certificates under
`/etc/ssl`. Where the system keeps them elsewhere, as Red Hat Enterprise Linux
keeps them under `/etc/pki`, verifying the server's certificate
(`trust_server_certificate` `no`, the default) may fail. Certificate
verification with the packaged OpenSSL has not been tested.
:::

## Tested versions

| How it was tested | SQL Server | ODBC driver | ODBC driver manager | Platform |
| --- | --- | --- | --- | --- |
| By the connector's test suite, against a SQL Server container | 2022 (`mcr.microsoft.com/mssql/server:2022-latest`, `linux/amd64`) | 18.1.1.1 | unixODBC 2.3.14 | macOS arm64 |
| By the connector's test suite, against a SQL Server container | 2022 (`mcr.microsoft.com/mssql/server:2022-latest`, `linux/amd64`) | 18.7.1.1 | unixODBC 2.3.14 | Linux arm64 |
| By querying through the packaged DuckDB extension, with the driver fetched by `bin/fetch-dependencies` and the versions the package uses ([Requirements](#requirements)), against a SQL Server container | 2022 | 18.7.1.1 | unixODBC 2.3.14 | Linux |

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/sqlserver-odbc/README.md).
