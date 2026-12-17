# Pushdown

When you query an attached table, a filter and the choice of columns may run
at the source, so that the source sends fewer rows and columns. This is
called pushdown.

A pushdown never changes the rows a query returns. Every connector is
required to return the same rows whether a filter runs at the source or in
the engine.

::: warning Whether a query fails can depend on where its filter runs
Some sources can hold values that a connector cannot read exactly, such as a
MySQL zero date. A read that returns one fails, so when a source holds such
values, whether a query fails can depend on whether its filter runs at the
source and excludes the row first. Each connector's page lists these values.
:::

## What may run at the source

For each scan of a table, DuckDB has three pieces of work that may run at the
source:

| Work | Example |
| --- | --- |
| Read the table | `FROM pg.public.orders` |
| Filter its rows | `WHERE id >= 2` |
| Select its columns, the [projection](./glossary.md#projection) | `SELECT id, customer` |

The connector decides how much of it runs at the source. The rest runs in
DuckDB.

A filter runs at the source only when the source compares with the meaning
of the columns' [Analytics types](./analytics-types.md#comparison-rules) and
the connector evaluates that comparison there. Where the source compares a
type differently, such as text under a case-insensitive collation, the
comparison runs in DuckDB. Some comparisons that agree are not yet evaluated
at the source, such as floating-point comparisons on PostgreSQL; each
connector page lists them.

::: info What the DuckDB extension offers
The extension offers only the comparisons its type mapping lists
([Type mapping](./duckdb.md#type-mapping)). A filter that calls a DuckDB
function is not offered, and stays in DuckDB.
:::

### The two requests

::: info In Spark
The requests below, and what `EXPLAIN` shows of them, are the DuckDB
extension's. The Spark adapter offers a scan's work in its own way
([Spark pushdown](./spark.md#pushdown)).
:::

The DuckDB extension offers a scan's work to the connector in at most two
requests, in this order:

1. **The whole offer:** the read, every filter the extension can offer, and
   the column selection. The connector returns how much of it runs at the
   source, and DuckDB runs the rest inside the scan. This request is sent
   only when at least one of the query's filters can be offered.
2. **The read alone:** the read of the columns the query uses, with every
   filter left in DuckDB. It is sent when the query has no filter the
   extension can offer, and then it is the only request. It is also sent when
   the connector cannot use the first request.

The query fails only when no request it sent can be used. The error then
gives the connector's reason for each request sent.

### How much of a filter moves

When a filter combines conditions with `AND`, connectors differ in how much
of it they move to the source:

| Connector | What moves |
| --- | --- |
| PostgreSQL, MySQL, SQL Server, Oracle | The whole filter, or none of it. One condition that cannot run at the source keeps every condition in DuckDB, and the scan reads every row of the table. |
| Salesforce | Each condition joined by the top-level `AND` moves on its own. The conditions that cannot run at Salesforce stay in DuckDB. A comparison on a text, Id, or reference field never runs at Salesforce, though `IS NULL` and `IS NOT NULL` on it do, so a lookup by Id or by name reads every record of the object ([Salesforce](../connectors/salesforce.md)). |
| DynamoDB | Of the conditions joined by the top-level `AND`, only the partition key's equality with a constant and, beside it, one comparison of the sort key with a constant move, as the key condition of a `Query`. Every other condition stays in DuckDB. Without the partition key's equality, the scan reads every item of the table ([DynamoDB](../connectors/dynamodb.md)). |

For example, on PostgreSQL, where `score` is a `real` column:

```sql
SELECT * FROM pg.public.orders WHERE id = 1 AND score > 0.5;
```

Comparisons on `real` run in DuckDB
([PostgreSQL types](../connectors/postgresql.md#types)), so `score > 0.5`
cannot run at PostgreSQL. `id = 1` then stays in DuckDB too, and the scan reads
every row of `orders`.

## What stays in DuckDB

Joins, aggregation, and other operations run in DuckDB, over the rows each
scan returns. The DuckDB extension does not offer them to the connector.

## Seeing what ran at the source

`EXPLAIN` shows the plan of a query. The scan of an attached table shows two
fields. `Local Plan` says whether any work the connector took remains in
DuckDB inside the scan, a filter or a column selection. `Local Filter` says
whether that remaining work includes a filter:

```sql
EXPLAIN SELECT id, customer FROM pg.public.orders WHERE id >= 2;
```

The first three results come from the first request, and the last from the
second ([The two requests](#the-two-requests)).

| Result | At the source | In DuckDB | `Local Plan` | `Local Filter` |
| --- | --- | --- | --- | --- |
| Complete pushdown | The read, every offered filter, and the column selection | Nothing more | `no` | `no` |
| Partial pushdown, filter at the source | The read and every offered filter | The column selection, inside the scan | `yes` | `no` |
| Partial pushdown, filter in DuckDB | The read, and on Salesforce and DynamoDB the conditions that can run there | The rest of the filter, and the column selection, inside the scan | `yes` | `yes` |
| The read alone: the query has no filter that can be offered, or the first request could not be used | The read of the columns the query uses | Every filter, in a `FILTER` node above the scan | `no` when the column selection runs at the source, otherwise `yes` | `no` |

In the PostgreSQL example above, the scan shows `Local Plan` `yes` and
`Local Filter` `yes`.

A filter that DuckDB kept for itself, such as one that calls a DuckDB
function, appears as a `FILTER` node above the scan, whatever the two fields
show.

::: details When a scan shows neither field
A scan whose work was never offered to the connector shows neither field. This
happens when DuckDB's filter pushdown optimizer is disabled. The scan then
reads the columns it is asked for, and DuckDB evaluates every filter.
:::

## What each connector runs at the source

Each connector page lists which filters and column selections run at its
source, by type:

| Connector | Pushdown |
| --- | --- |
| PostgreSQL | [Pushdown](../connectors/postgresql.md#pushdown) |
| MySQL | [Pushdown](../connectors/mysql.md#pushdown) |
| SQL Server | [Pushdown](../connectors/sqlserver.md#pushdown) |
| Oracle | [Pushdown](../connectors/oracle.md#pushdown) |
| Salesforce | [Pushdown](../connectors/salesforce.md#pushdown) |
| DynamoDB | [Pushdown](../connectors/dynamodb.md#pushdown) |
