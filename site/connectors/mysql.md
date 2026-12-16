# MySQL

The MySQL connector reads the tables and views of a MySQL server through the
ADBC Driver Foundry MySQL driver. It reads MySQL's `information_schema` for
[table metadata](../guide/glossary.md#table-metadata) and declared meaning, and runs filters at MySQL when MySQL
evaluates them with the same meaning.

## Connecting

The ATTACH name is `mysql`.

| Option | Type | Required | Secret | Default | Meaning |
| --- | --- | --- | --- | --- | --- |
| `host` | String | Yes | No | — | Host name or address of the MySQL server |
| `port` | Integer | No | No | `3306` | TCP port of the MySQL server |
| `user` | String | Yes | No | — | Account to connect as |
| `password` | String | No | Yes | — | Password of the account |
| `tls` | String | No | No | `preferred` | `true` verifies the server's certificate, `skip-verify` encrypts without verifying it, `preferred` encrypts when the server offers TLS, and `false` does not encrypt |
| `tinyint1_as_boolean` | Boolean | No | No | `false` | Maps `tinyint(1)` to `Boolean` instead of `Byte`; see [`tinyint(1)` and booleans](#tinyint-1-and-booleans) |

```sql
ATTACH 'mysql' AS my (TYPE scalardb_analytics_connectors,
    host 'db.example.com', user 'analyst', password '...');
SELECT * FROM my.sales.orders WHERE id = 1;
```

The connection names no default database. The schemas of the attached
catalog are MySQL's databases.

::: tip Keep the password out of statements
A DuckDB secret can hold the connection options instead of the ATTACH
statement ([Using with DuckDB](../guide/duckdb.md)).
:::

::: info Session settings the connector fixes
Every session runs with `time_zone='+00:00'`, the character set `utf8mb4`,
and `sql_mode='NO_BACKSLASH_ESCAPES'`, so `TIMESTAMP` values arrive as UTC
instants. A zero date is read as an error rather than as NULL.
:::

## Requirements

The package includes the MySQL driver, so there is nothing to install. The
connector is in the packages of every platform.

| Dependency | License | Included in the package | Tested version |
| --- | --- | --- | --- |
| ADBC Driver Foundry Driver for MySQL | Apache-2.0 | Yes | 0.8.0 |

The connector accepts driver versions from 0.8.0 up to, but excluding,
0.9.0.

::: info Licenses inside the driver
The driver is one self-contained library built with `go-sql-driver/mysql`.
Its bundled license file lists the licenses of what it contains. All are
permissive except `go-sql-driver/mysql`, which is MPL-2.0; the package's
`LICENSES/` states where its source code is available.
:::

## Types

The source type of a column is its `COLUMN_TYPE`, such as `int unsigned`,
`decimal(10,2)`, or `enum('a','b')`. The last column lists the comparisons
between two values of the type that MySQL evaluates; a dash means the query
engine evaluates them after the read.

| MySQL type | Analytics type | Evaluated at the source |
| --- | --- | --- |
| `tinyint`, `smallint`, `mediumint`, `int`, `bigint` | `Byte`, `SmallInt`, `Int`, `Int`, `BigInt`; `tinyint(1)` is also `Byte` by default | Equality and ordering |
| `tinyint(1)` with `tinyint1_as_boolean` | `Boolean` | Equality and ordering |
| `bit(1)` | `Boolean` | Equality and ordering |
| `tinyint unsigned`, `smallint unsigned`, `mediumint unsigned`, `int unsigned`, `bigint unsigned` | `UnsignedByte`, `UnsignedSmallInt`, `UnsignedInt`, `UnsignedInt`, `UnsignedBigInt` | Equality and ordering |
| `float`, `double` | `Float`, `Double` | — |
| `decimal(p,s)` | `Decimal(p, s)` | Equality and ordering |
| `varchar(n)`, `tinytext`, `text`, `mediumtext`, `longtext` | `Text` | Equality and ordering on columns under `utf8mb4_0900_bin`, with a constant without NUL[^nul] or with another such column |
| `char(n)` | `Text` | — |
| `binary(n)`, `varbinary(n)`, `tinyblob`, `blob`, `mediumblob`, `longblob` | `Blob` | — |
| `date` | `Date` | Equality and ordering, with a constant from year 1 to 9999 |
| `datetime(fsp)` | `Timestamp` | Equality and ordering, with a constant from year 1 to 9999 |
| `timestamp(fsp)` | `TimestampTz` | Equality and ordering, with a constant from year 1 to 9999 |
| `year` | `Year` | — |
| `enum(...)` | `Enum`, with the members in declaration order | — |
| `json` | `Json` | — |

[^nul]: The character with code 0. A comparison with a text constant that
    contains it runs in the query engine.

::: details How MySQL compares differently from the Analytics types
A comparison that MySQL evaluates with a different meaning runs in the query
engine instead.

| MySQL type | MySQL's comparison |
| --- | --- |
| `tinyint(1)` with `tinyint1_as_boolean`, `bit(1)` | Compares `TRUE` and `FALSE` as 1 and 0 |
| `float`, `double` | The same; MySQL stores no NaN or infinity |
| `varchar(n)` and the text types | Follows the column's collation; under `utf8mb4_0900_bin`, a binary `NO PAD` collation, the same |
| `char(n)` | MySQL drops trailing spaces when it reads the value; otherwise follows the collation |
| Binary string types | The same; `binary(n)` values are padded with zero bytes |
| `timestamp(fsp)` | The same under the fixed UTC session time zone |
| `year` | The same equality |
| `enum(...)` | Equality follows the enum's collation; ordering follows declaration |
| `json` | MySQL compares JSON values |
| Every other type | The same |

Some comparisons agree with the Analytics comparison but are not yet
evaluated at MySQL, so they run in the query engine: floating-point, binary
string, and year comparisons, and enum equality.
:::

### `tinyint(1)` and booleans

MySQL has no boolean type: `BOOL` and `BOOLEAN` declare `tinyint(1)`, which
holds any `tinyint`, such as 2. By default `tinyint(1)` maps to `Byte`, which
carries every value. With `tinyint1_as_boolean`, it maps to `Boolean`, as a
schema that declares `BOOLEAN` means, and a value other than 0 and 1 is a
`data` error. `bit(1)` holds only 0 and 1 and is always `Boolean`.

::: warning A filter on such a column can decide whether the query fails
MySQL compares a value such as 2 as equal to neither `TRUE` nor `FALSE`. A
filter that runs at MySQL and excludes the row, such as `= TRUE`, skips it
without failing, while one that returns the row, such as `<> TRUE`, fails the
read. When the filter stays in the query engine, the row is read first, so
both fail.
:::

The option changes the table metadata the connector derives, and leaves the
source metadata as it was read.

### Not mapped

- `time`: MySQL `time` represents elapsed time of up to ±838 hours rather than
  a time of day, so its range does not fit `Time`.
- `bit(n)` for n above 1, `set`, spatial types, and types added later, such
  as `vector`.

::: warning Left out of `SELECT *` without notice
In DuckDB, a column of these types is silently left out of `SELECT *`, and
naming it fails with the reason. To find such columns, see
[Finding columns that were left out](../guide/duckdb.md#finding-columns-that-were-left-out).
:::

### Values that are errors

These values cannot be carried exactly, and a read that returns one fails
with a `data` error:

- the zero date and datetime (`0000-00-00`), and dates with a zero month or
  day, which only a non-strict `sql_mode` stores;[^zero]
- the zero year (`0000`);
- an enum's error value `''`, which a non-strict `sql_mode` stores for an
  invalid value; in an enum that declares `''` as a member, it reads as that
  member;
- with `tinyint1_as_boolean`, a `tinyint(1)` other than 0 and 1.

[^zero]: A zero date or datetime currently fails with a `data-source` error;
    see [Known limitations](#known-limitations).

::: warning Whether such a query fails can depend on where its filter runs
A read fails only when it returns one of these values. A filter that runs at
MySQL can exclude the row before it is returned, so the query succeeds. When
the filter stays in the query engine, the row is read first, so the same query
fails. See [Pushdown](#pushdown) for which filters run at MySQL.
:::

## Source metadata

For each table, the connector returns what `information_schema` shows the
reading account about it ([Source metadata](../guide/source-metadata.md)).

| What you get | Where it comes from |
| --- | --- |
| Database, name, and kind (`BASE TABLE` or `VIEW`) of the table | `TABLES` |
| Table comment, for a base table | `TABLE_COMMENT` |
| View definition, for views; `null` when the account may not see it | `VIEWS.VIEW_DEFINITION` |
| Whether columns may be hidden from the account | The account's `SELECT` grants |
| Primary key and unique keys, with column prefix lengths and functional key parts | `STATISTICS` |
| Foreign keys | `KEY_COLUMN_USAGE` |
| CHECK constraints, and whether each is enforced | `CHECK_CONSTRAINTS`, `TABLE_CONSTRAINTS` |
| Each column's name, position, nullability, declared type, character set, collation, and comment | `COLUMNS` |
| How a column is filled: a literal default, a default expression, `AUTO_INCREMENT`, or a stored or virtual generated column | `COLUMN_DEFAULT`, `EXTRA`, `GENERATION_EXPRESSION` |

Expressions and view definitions appear as MySQL prints them. Statistics,
engines, partitions, triggers, `ON UPDATE` clauses, foreign key actions, and
privileges other than `SELECT` grants are not read.

MySQL offers no identifiers for tables or columns besides their names. A
unique index with a functional key part stays in the source metadata only; a
unique column prefix makes its column unique.

For example, a column `code varchar(20) NOT NULL COMMENT 'Order code'`
appears as:

```json
{
  "name": "code",
  "ordinal_position": 3,
  "nullable": false,
  "data_source_type": "varchar(20)",
  "data_type": "varchar",
  "character_set": "utf8mb4",
  "collation": "utf8mb4_0900_ai_ci",
  "comment": "Order code",
  "value_source": null
}
```

::: details What an account without full privileges sees
`information_schema` shows a table only to an account with some privilege on
it, and a column only to one with a privilege on the column or above it.

- `SELECT` at the global, database, or table level covers every column.
  Without one, the table metadata is marked incomplete
  (`columns_may_be_hidden`).
- A requested table that `information_schema` does not show is "does not
  exist" when the account holds `SELECT` at the global or database level, and
  otherwise "not found": the table may exist and be hidden. No table is
  "permission denied".
- Only grants made to the account itself are visible. Privileges held through
  roles cannot be confirmed, so a table readable only through a role has
  incomplete table metadata, and a table not shown is "not found".
- In a read, MySQL checks privileges before existence: a missing table or
  column is "does not exist", and a denied table or column access is
  "permission denied" whether or not the target exists. A column of the table
  metadata a query was planned with that a table which may hide columns no
  longer shows is "not found". The error calls it a
  [registered](../guide/glossary.md#registration) column; in DuckDB, it is a
  column of the table metadata the extension read for the table.
- The lists of databases and tables hold what the account can see.

Table metadata marked incomplete says that some columns may be hidden from
the account. In DuckDB, incomplete table metadata has no visible effect: the extension treats the table like any other.
:::

::: details Full example: a table and its source metadata
This table in database `metadata_test`:

```sql
CREATE TABLE filled (
  id bigint AUTO_INCREMENT PRIMARY KEY,
  parent_id bigint,
  code varchar(20) NOT NULL COMMENT 'Order code',
  amount int,
  doubled int AS (amount * 2) STORED,
  created_at timestamp DEFAULT CURRENT_TIMESTAMP,
  status enum('new', 'done') DEFAULT 'new',
  CONSTRAINT filled_parent FOREIGN KEY (parent_id) REFERENCES parent (id),
  CONSTRAINT amount_non_negative CHECK (amount >= 0),
  UNIQUE KEY code_prefix (code(4))
) COMMENT 'Order lines';
```

has this source metadata on MySQL 8.4.13, read by an account with `SELECT` on
the database:

```json
{
  "schema": "metadata_test",
  "name": "filled",
  "kind": "BASE TABLE",
  "comment": "Order lines",
  "definition": null,
  "columns_may_be_hidden": false,
  "columns": [
    {
      "name": "id",
      "ordinal_position": 1,
      "nullable": false,
      "data_source_type": "bigint",
      "data_type": "bigint",
      "character_set": null,
      "collation": null,
      "comment": null,
      "value_source": { "kind": "auto_increment" }
    },
    {
      "name": "parent_id",
      "ordinal_position": 2,
      "nullable": true,
      "data_source_type": "bigint",
      "data_type": "bigint",
      "character_set": null,
      "collation": null,
      "comment": null,
      "value_source": null
    },
    {
      "name": "code",
      "ordinal_position": 3,
      "nullable": false,
      "data_source_type": "varchar(20)",
      "data_type": "varchar",
      "character_set": "utf8mb4",
      "collation": "utf8mb4_0900_ai_ci",
      "comment": "Order code",
      "value_source": null
    },
    {
      "name": "amount",
      "ordinal_position": 4,
      "nullable": true,
      "data_source_type": "int",
      "data_type": "int",
      "character_set": null,
      "collation": null,
      "comment": null,
      "value_source": null
    },
    {
      "name": "doubled",
      "ordinal_position": 5,
      "nullable": true,
      "data_source_type": "int",
      "data_type": "int",
      "character_set": null,
      "collation": null,
      "comment": null,
      "value_source": { "kind": "generated", "generation": "stored", "expression": "(`amount` * 2)" }
    },
    {
      "name": "created_at",
      "ordinal_position": 6,
      "nullable": true,
      "data_source_type": "timestamp",
      "data_type": "timestamp",
      "character_set": null,
      "collation": null,
      "comment": null,
      "value_source": { "kind": "default_expression", "expression": "CURRENT_TIMESTAMP" }
    },
    {
      "name": "status",
      "ordinal_position": 7,
      "nullable": true,
      "data_source_type": "enum('new','done')",
      "data_type": "enum",
      "character_set": "utf8mb4",
      "collation": "utf8mb4_0900_ai_ci",
      "comment": null,
      "value_source": { "kind": "default", "value": "new" }
    }
  ],
  "primary_key": { "columns": ["id"] },
  "unique_keys": [
    {
      "name": "code_prefix",
      "keys": [{ "kind": "column", "column": "code", "prefix_length": 4 }]
    }
  ],
  "foreign_keys": [
    {
      "name": "filled_parent",
      "columns": ["parent_id"],
      "referenced": { "schema": "metadata_test", "table": "parent", "columns": ["id"] }
    }
  ],
  "checks": [{ "name": "amount_non_negative", "expression": "(`amount` >= 0)", "enforced": true }]
}
```
:::

::: info The document's shape can change between connector versions
Source metadata stored before such a change cannot be compared with newly
retrieved source metadata.
:::

## Pushdown

| Work | Runs at MySQL when |
| --- | --- |
| Filter | It combines comparisons and null tests with AND, OR, and NOT, and every comparison is between columns and constants of one type and is evaluated at the source by the [type mapping](#types). The whole filter moves, or none of it does. |
| Column selection | It selects plain columns, and no filter stays in the query engine below it |

Work that does not run at MySQL runs in the query engine, and the query
returns the same rows ([Pushdown](../guide/pushdown.md)). Whether it fails can
depend on where its filter runs; see
[Values that are errors](#values-that-are-errors).

## Known limitations

This comes from the driver and is not yet handled by the connector:

- A zero date or datetime fails the read with a `data-source` error rather
  than a `data` error: the driver rejects the value while it builds a batch,
  and the error reaches the connector only as text.

## Tested versions

Tested by the connector's test suite against a MySQL container of each
version:

| MySQL | ADBC driver | Platform |
| --- | --- | --- |
| 8.4.13 | 0.8.0 | macOS arm64 |
| 9.7.4 | 0.8.0 | macOS arm64 |

The full developer reference is the connector's
[README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/mysql/README.md).
