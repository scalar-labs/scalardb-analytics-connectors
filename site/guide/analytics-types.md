# Analytics types

Every column a connector returns has an Analytics type. Analytics types are
one set of types that every connector and every query engine integration
shares: each type has one meaning and one comparison rule, whichever source
the value comes from and whichever engine reads it.

## Why one set of types

Sources name and compare the same kind of value in different ways. Analytics
types give each kind one name and one rule:

| At | What happens |
| --- | --- |
| The source | The connector maps each source type to an Analytics type, as its type mapping states. PostgreSQL `uuid` and SQL Server `uniqueidentifier` both become Uuid. |
| The query engine | The engine integration maps each Analytics type to one engine type. In DuckDB, Uuid becomes UUID ([type mapping](./duckdb.md#type-mapping)). |

A type follows the source's declaration, not the shape of its values. A
PostgreSQL `text` column is Text, even though Text and Uuid values are both
stored as strings.

::: info Why it matters for queries
Because one Analytics type has one meaning, values from different sources can
be compared and joined. A filter on a column always has the meaning of the
column's Analytics type, whether it runs at the source or in the engine
([Pushdown](./pushdown.md)).
:::

## Comparison rules

Each type defines which values are equal and, where the type has one, how
values are ordered. A comparison with NULL is NULL, as in SQL.

Sources and engines may compare the same kind of value differently. For
example, one source compares time-with-time-zone values by time and zone, as
PostgreSQL does, while another may compare them after converting to UTC. Both
map to TimeWithTimeZone, and the Analytics rule decides:
`10:00:00+09` and `01:00:00+00` differ.

Each connector page states how its source compares each type differently and
which comparisons it runs at the source ([Connectors](../connectors.md)).
The DuckDB and Spark pages do the same for their engines
([DuckDB type mapping](./duckdb.md#type-mapping),
[Spark type mapping](./spark.md#type-mapping)).

::: tip A comparison without an Analytics meaning
Where the table below defines no equality or ordering, a comparison has no
Analytics meaning. The engine still evaluates it with its own rules, but it is
never handed to a connector.
:::

## The types

| Type | Equality | Ordering |
| --- | --- | --- |
| Boolean | The same value | false before true |
| Byte, SmallInt, Int, BigInt | The same number | Numeric |
| UnsignedByte, UnsignedSmallInt, UnsignedInt, UnsignedBigInt | The same number | Numeric |
| Float, Double | The same number; -0 equals +0, and NaN equals NaN | Numeric, with NaN after every other value[^nan] |
| Decimal(p, s), p from 1 to 76 | The same number | Numeric |
| Text | The same UTF-8 bytes; no normalization, case folding, or padding, so trailing spaces count | By UTF-8 bytes, which is code point order |
| Blob | The same bytes | By bytes |
| Date | The same date | Chronological |
| Time | The same time of day | Chronological |
| Timestamp | The same date and time, without a time zone | Chronological |
| TimestampTz | The same instant | Chronological by instant |
| Duration | The same length | By length |
| Interval | The same months, days, and nanoseconds each, so 1 month and 30 days differ | Not defined: months and days have no fixed length |
| Array(T) | Not defined | Not defined |
| Map(K, V) | Not defined | Not defined |
| Struct(f1: T1, ...) | Not defined | Not defined |
| Uuid | The same 36-character canonical text | Not defined |
| Json | The same JSON text[^json] | Not defined |
| Enum | The same member label | Not defined |
| Year | The same year | Not defined |
| TimeWithTimeZone | The same time and zone | Not defined |

Precision and scale, timestamp units and time zones, nullability, and nesting
are carried with each column's type.

::: details Types that keep their meaning only as columns
A Uuid, Json, Enum, Year, or TimeWithTimeZone column keeps its type while it is
selected unchanged. After an expression, the result has the engine's type: a
Uuid column passed through a substring function becomes a string, and a Year
column after addition becomes an integer.
:::

[^nan]: This is the floating-point order PostgreSQL, DuckDB, and Spark use.
    Under IEEE 754 comparison, NaN equals nothing.
[^json]: The same JSON text is the same JSON value only when the source emits
    JSON in canonical form.

## Unsupported columns

A connector may meet a source type it cannot map to an Analytics type. The
column is then unsupported: it keeps its name, position, nullability, and
source type, and has no Analytics type.

Unsupported is not a type. Analytics types are the types the connectors have
declared they can carry, so a column outside them is reported as such, never
converted to a nearby type.

| Reason | Meaning |
| --- | --- |
| Not mapped | The connector's type mapping states that the type is not mapped |
| Mapping not implemented | The type mapping defines a mapping, but this connector version cannot produce the values without changing them. A later version may map it. |
| Parameter out of range | A parameter such as precision exceeds the range the mapping accepts |

Selecting an unsupported column fails, and its values are never read. In
DuckDB, `SELECT *` leaves such columns out
([Columns without an Analytics type](./duckdb.md#columns-without-an-analytics-type)),
and in Spark the table's schema does
([Columns without a Spark type](./spark.md#columns-without-a-spark-type)).

::: warning Values a supported column cannot carry
A supported column can still hold a value its Analytics type cannot carry
exactly, such as PostgreSQL `numeric` `NaN`. Reading such a value fails with
the `data` error kind. Each connector page lists these values.

Some connectors have known exceptions, where such a value is returned changed
or fails with another error kind. For example, SQL Server `datetime` values
are returned rounded to the millisecond. Each connector page lists its
exceptions under Known limitations.
:::
