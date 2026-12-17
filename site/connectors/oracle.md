# Oracle

The Oracle connector reads the tables and views of an Oracle Database through
the Oracle Instant Client ODBC driver. It reads Oracle's `ALL_*` data
dictionary views for
[table metadata](../guide/glossary.md#table-metadata) and declared meaning,
and runs filters at Oracle when Oracle evaluates them with the same meaning.

::: warning Not in the packages yet, with a driver you install
The packages of every platform leave the connector out until a package test
checks it with an Instant Client you install. The connector API library
includes it when built with the `oracle` feature. To use it, install the
Oracle Instant Client and unixODBC yourself; see
[Requirements](#requirements).
:::

## Connecting

The ATTACH name is `oracle`. The connector connects to
`//host:port/service_name`, Oracle's Easy Connect form, and authenticates
with a database user and password.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `host` | String | Yes | No | — | Host name or address of the Oracle listener; an IPv6 address may be given with or without brackets |
| `port` | String | No | No | `1521` | Port of the Oracle listener |
| `service_name` | String | Yes | No | — | Service name of the database to connect to, such as a pluggable database's |
| `user` | String | Yes | No | — | Database user |
| `password` | String | No | Yes | — | Password of the user |

Every option is a string, `port` included: DuckDB accepts `port '1521'` and
rejects `port 1521`.

```sql
ATTACH 'oracle' AS ora (TYPE scalardb_analytics_connectors,
    host 'db.example.com', port '1521', service_name 'FREEPDB1',
    user 'analyst', password '...');
SELECT * FROM ora.sales.orders WHERE id = 1;
```

The schemas of the attached catalog are Oracle's schemas. Oracle stores
unquoted names in upper case, such as `SALES` and `ORDERS`, and DuckDB
resolves `sales.orders` to them because it matches a name that differs only
in case ([Name resolution](../guide/duckdb.md#name-resolution)).

An option containing `;` fails with `invalid settings`, because the driver
ends a value at `;` however it is written.

::: tip Keep the password out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

::: info Session settings the connector fixes
Right after connecting, every session sets `TIME_ZONE` to `+00:00`,
`NLS_NUMERIC_CHARACTERS` to `.,`, and `NLS_COMP` and `NLS_SORT` to
`BINARY`. The connector also turns off the driver's failover, so that a
broken connection is not reopened behind the session.
:::

## Requirements

::: warning Install the Oracle Instant Client yourself
The Oracle Instant Client is under the Oracle Technology Network License,
which does not allow the connectors to redistribute it. Download the Instant
Client Basic and ODBC packages from Oracle and unpack both into a directory
named `instantclient` in the ODBC driver directory
([Driver directories](../guide/duckdb.md#driver-directories)).
:::

| Dependency | License | Installed by | Tested versions |
| --- | --- | --- | --- |
| Oracle Instant Client Basic and ODBC packages | Oracle Technology Network License, not free | You | 23.3.0.23.09, 23.26.4.0.0 |
| unixODBC, the ODBC driver manager, on Linux and macOS | LGPL-2.1 | You | 2.3.14 |

The connector loads the driver from `instantclient/libsqora` in the ODBC
driver directory: the driver's shared library, or a link to it, under that
exact name. The library is `libsqora.so.23.1` on Linux and
`libsqora.dylib.23.1` on macOS. Drivers registered with the driver manager
are not used. The driver loads the Instant Client Basic libraries, such as
`libclntsh`, from its own directory, which is why both packages go into
`instantclient`. It finds unixODBC's `libodbcinst` on the library search
path.

::: warning Instant Client 23 or later
Earlier ODBC drivers, such as 21.10, describe a `BOOLEAN` column as a
floating-point number and return 1.0 and 0.0, which the connector does not
read as `Boolean`.
:::

## Types

The source type of a column comes from `ALL_TAB_COLS`. A built-in type is
spelled with its parameters, such as `NUMBER(10,2)`, `NUMBER(*,0)` for a
`NUMBER` with a scale and no precision, `VARCHAR2(20 CHAR)`, `CHAR(5 BYTE)`,
`NVARCHAR2(20)`, `RAW(16)`, `FLOAT(126)`, or `TIMESTAMP(6) WITH TIME ZONE`.
An object type is spelled by its name qualified with its owner, such as
`MDSYS.SDO_GEOMETRY`. A column with a domain maps as its built-in type.

The last column lists the comparisons between two values of the type that
Oracle evaluates; a dash means the query engine evaluates them after the
read.

| Oracle type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `NUMBER(p,s)`, 0 ≤ s ≤ p | `Decimal(p, s)` | Equality and ordering |
| `BINARY_FLOAT`, `BINARY_DOUBLE` | `Float`, `Double` | — |
| `BOOLEAN` | `Boolean` | — |
| `CHAR(n)`, `NCHAR(n)`, `VARCHAR2(n)`, `NVARCHAR2(n)` | `Text` | — |
| `RAW(n)` | `Blob` | — |
| `DATE` | `Timestamp`, to the second | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31, other than 1582-10-05 to 1582-10-14 |
| `TIMESTAMP(n)`, n ≤ 6 | `Timestamp` | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31, other than 1582-10-05 to 1582-10-14 |
| `TIMESTAMP(n) WITH TIME ZONE`, n ≤ 6 | `TimestampTz`: the instant, without the offset or region | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31, other than 1582-10-05 to 1582-10-14 |
| `TIMESTAMP(n) WITH LOCAL TIME ZONE`, n ≤ 6 | `TimestampTz` | Equality and ordering, with a constant from 0001-01-01 to 9999-12-31, other than 1582-10-05 to 1582-10-14 |

Oracle reads a constant on a day its calendar skips, 1582-10-05 to
1582-10-14, as 1582-10-15, so a comparison with one runs in the query engine.

::: details How Oracle compares differently from the Analytics types
A comparison that Oracle evaluates with a different meaning runs in the query
engine instead.

| Oracle type | Oracle's comparison |
| --- | --- |
| `BINARY_FLOAT`, `BINARY_DOUBLE` | The same: NaN equals NaN and orders after positive infinity |
| `CHAR`, `NCHAR` | Blank-padded, so trailing spaces are ignored; follows the collation and `NLS_COMP` |
| `VARCHAR2`, `NVARCHAR2` | Follows the collation and `NLS_COMP`, which may ignore case and accents |
| `CLOB`, `NCLOB`, `BLOB` | Not comparable |
| `TIMESTAMP(n) WITH TIME ZONE`, `WITH LOCAL TIME ZONE` | The same: by instant |
| Every other type | The same |

Some comparisons agree with the Analytics comparison but are not yet
evaluated at Oracle, so they run in the query engine: floating-point, `RAW`,
and `BOOLEAN` comparisons.
:::

Oracle reads an empty `VARCHAR2` or `RAW` value as NULL, so it holds no empty
`Text` or `Blob` value.

### Not mapped

- `LONG`, `LONG RAW`, `ROWID`, `UROWID`, `BFILE`, `INTERVAL YEAR TO MONTH`,
  `INTERVAL DAY TO SECOND`, `JSON`, `VECTOR`, `XMLTYPE`, spatial types, and
  other object types;
- `FLOAT(b)`, a decimal number of up to 126 binary digits, which no Analytics
  type carries exactly;
- `NUMBER` without a precision, with a negative scale, or with a scale
  greater than the precision, with the reason "parameter out of range";
- `TIMESTAMP(n)` and its time zone forms with n from 7 to 9, which hold a
  fraction of a microsecond, with the reason "parameter out of range".

These types map in principle but are unsupported in this version, with the
reason "mapping not implemented", because the reader takes each value into a
buffer of a fixed length and cannot read values of unbounded length whole:

- `CLOB` and `NCLOB`, which would map to `Text`;
- `BLOB`, which would map to `Blob`.

::: warning Left out of `SELECT *` without notice
In DuckDB, a column of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

Every `NUMBER(p,s)` value fits `Decimal(p, s)`, and a `TIMESTAMP(n)` with
n ≤ 6 has no fraction of a microsecond. The one value that cannot be read is
a Julian leap day that the proleptic Gregorian calendar does not have, such
as 1500-02-29 in a `DATE` or `TIMESTAMP` column. A read that returns one
fails with an `internal` error rather than a `data` error
([Known limitations](#known-limitations)).

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
Oracle can exclude the row before it is returned, so the query succeeds. When
the filter stays in the query engine, the row is read first, so the same query
fails. See [Pushdown](#pushdown) for which filters run at Oracle.
:::

## Source metadata

For each table or view, the connector returns what the `ALL_*` data
dictionary views declare about it
([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| Schema, name, and kind (table or view) | `ALL_TABLES`, `ALL_VIEWS` |
| Object ID | `ALL_OBJECTS` |
| Table and column comments | `ALL_TAB_COMMENTS`, `ALL_COL_COMMENTS` |
| View definition, for views | `ALL_VIEWS.TEXT` |
| Each column's name, ID, nullability, type, type owner, length, precision, scale, character length, and whether the length counts characters or bytes | `ALL_TAB_COLS`, without hidden columns |
| How a column is filled: an identity column, a virtual column with its expression, or a default with its expression and whether it applies on NULL | `ALL_TAB_COLS`: `IDENTITY_COLUMN`, `VIRTUAL_COLUMN`, `DATA_DEFAULT`, `DEFAULT_ON_NULL` |
| Primary key, unique keys, foreign keys, and CHECK constraints, with whether each is enforced and validated | `ALL_CONSTRAINTS`, `ALL_CONS_COLUMNS` |
| Unique indexes on columns that back no primary key or unique constraint | `ALL_INDEXES`, `ALL_IND_COLUMNS` |

Definitions and expressions appear as Oracle stores them, such as
`"AMOUNT"*2`. Each is `{"text": ...}`, or the reason it is not read:
`"too_long"` when it is longer than the connector reads
([Known limitations](#known-limitations)), or `"not_utf8"` when its
conversion to UTF-8 is not valid UTF-8. Statistics, storage, partitions,
privileges, triggers, non-unique indexes, and unique indexes on expressions
are not read.

A NOT NULL constraint that is enabled and validated is the column's
nullability, not one of the `checks`. One that is disabled or not validated
appears among the `checks`. A constraint that involves a hidden column, such
as an invisible one, is not read, because the columns do not list that
column.

The table's [source identifier](../guide/glossary.md#source-identifier) is
its `object_id`. Columns have none: Oracle renumbers the columns after a
dropped one, so no column number identifies a column across changes.
Constraints are missing when a foreign key's referenced table is not visible
or a CHECK expression is not read.

For example, a virtual column `doubled NUMBER(12, 2) GENERATED ALWAYS AS (amount * 2) VIRTUAL`
appears as:

```json
{
  "name": "DOUBLED",
  "column_id": 3,
  "nullable": true,
  "data_type": "NUMBER",
  "data_type_owner": null,
  "data_length": 22,
  "data_precision": 12,
  "data_scale": 2,
  "char_length": 0,
  "char_used": null,
  "comment": null,
  "value_source": { "kind": "virtual", "expression": { "text": "\"AMOUNT\"*2" } }
}
```

::: details What a credential without full privileges sees
The `ALL_*` views show only the tables the credential has a privilege on,
such as `SELECT`, `READ`, or `INSERT`, or that a system privilege such as
`SELECT ANY TABLE` grants. A requested table that is not found is therefore
"not found". A table the credential sees shows every column. Lists hold every
schema of a user that Oracle does not maintain (`ORACLE_MAINTAINED` is `N`),
and only the tables and views the credential can see.
:::

::: details Full example: a table and its source metadata
This table in schema `SALES`:

```sql
CREATE TABLE sales.orders (
  id NUMBER(10) GENERATED ALWAYS AS IDENTITY CONSTRAINT orders_pkey PRIMARY KEY,
  amount NUMBER(10, 2) DEFAULT 0 NOT NULL CONSTRAINT orders_amount_check CHECK (amount >= 0),
  doubled NUMBER(12, 2) GENERATED ALWAYS AS (amount * 2) VIRTUAL
);
COMMENT ON TABLE sales.orders IS 'Orders';
COMMENT ON COLUMN sales.orders.amount IS 'Order total';
```

has this source metadata on Oracle Database 23ai Free 23.26.3. The
`object_id` differs per database, and the default keeps the space after `0`
as Oracle stores it.

```json
{
  "namespace": "SALES",
  "name": "ORDERS",
  "object_id": 73427,
  "kind": "table",
  "comment": "Orders",
  "definition": null,
  "columns": [
    {
      "name": "ID",
      "column_id": 1,
      "nullable": false,
      "data_type": "NUMBER",
      "data_type_owner": null,
      "data_length": 22,
      "data_precision": 10,
      "data_scale": 0,
      "char_length": 0,
      "char_used": null,
      "comment": null,
      "value_source": { "kind": "identity" }
    },
    {
      "name": "AMOUNT",
      "column_id": 2,
      "nullable": false,
      "data_type": "NUMBER",
      "data_type_owner": null,
      "data_length": 22,
      "data_precision": 10,
      "data_scale": 2,
      "char_length": 0,
      "char_used": null,
      "comment": "Order total",
      "value_source": { "kind": "default", "expression": { "text": "0 " }, "on_null": false }
    },
    {
      "name": "DOUBLED",
      "column_id": 3,
      "nullable": true,
      "data_type": "NUMBER",
      "data_type_owner": null,
      "data_length": 22,
      "data_precision": 12,
      "data_scale": 2,
      "char_length": 0,
      "char_used": null,
      "comment": null,
      "value_source": { "kind": "virtual", "expression": { "text": "\"AMOUNT\"*2" } }
    }
  ],
  "primary_key": { "name": "ORDERS_PKEY", "columns": ["ID"], "enforced": true, "validated": true },
  "unique_keys": [],
  "foreign_keys": [],
  "checks": [
    {
      "name": "ORDERS_AMOUNT_CHECK",
      "expression": { "text": "amount >= 0" },
      "enforced": true,
      "validated": true
    }
  ]
}
```
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
retrieved source metadata.
:::

## Pushdown

| Work | Runs at Oracle when |
| --- | --- |
| Filter | It combines comparisons and null tests with AND, OR, and NOT, and every comparison is between columns and constants of one type and is evaluated at the source by the [type mapping](#types). A Boolean column or constant is never sent as a condition by itself, because no `BOOLEAN` comparison runs at Oracle. The whole filter moves, or none of it does. |
| Column selection | It selects plain columns, and no filter stays in the query engine below it |

Work that does not run at Oracle runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

These come from Oracle's calendar, and are not yet handled by the connector:

- Oracle dates before 1582-10-15 are in the Julian calendar, and Oracle
  counts years before 1 without a year 0. The connector returns such a date
  as the proleptic Gregorian date and time with the same year, month, day,
  and time, so -4712-01-01 is returned as -4712-01-01. Comparisons at Oracle
  use the same fields, so a filter that runs at Oracle selects the rows the
  returned values select.
- A Julian leap day that the proleptic Gregorian calendar does not have, such
  as 1500-02-29, has no timestamp with the same fields. The reader fails
  converting it, and the read fails with an `internal` error.

A view definition, CHECK condition, or column expression is read only up to
32,760 bytes in the database character set and 32,767 bytes once converted
to UTF-8. In an `AL32UTF8` database, the default, that is 32,760 bytes of
UTF-8. A longer value is `"too_long"` in the source metadata, and a longer
CHECK condition leaves the table's constraints missing.

## Tested versions

Tested by the connector's test suite against an Oracle Database container
(`gvenzl/oracle-free:23-slim-faststart`):

| Oracle Database | ODBC driver | ODBC driver manager | Platform |
| --- | --- | --- | --- |
| 23ai Free 23.26.3 | Instant Client 23.3.0.23.09 | unixODBC 2.3.14 | macOS arm64 |
| 23ai Free 23.26.3 | Instant Client 23.26.4.0.0 | unixODBC 2.3.14 | Linux x86_64 |

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/oracle/README.md).
