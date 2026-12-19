# Connectors

Each source you query, such as PostgreSQL or Salesforce, has its own
connector. It reads the source's data into your query engine. Along with the
data, it returns what the source declares about that data as source metadata.

The connectors are part of
[ScalarDB Analytics](./guide/glossary.md#scalardb-analytics), whose other
components reach data sources through them. A connector is built once per
source and serves whichever query engine you run. Without ScalarDB Analytics,
you use the connectors today through the DuckDB extension
([Using with DuckDB](./guide/duckdb.md)).

::: info Where source metadata is available today
The DuckDB extension brings the data and the column types into DuckDB, but
not the source metadata. Today source metadata is available through the C API
of the [connector API library](./guide/glossary.md#connector-api-library). Within ScalarDB Analytics, it is intended for
the Semantic Catalog ([Source metadata](./guide/source-metadata.md#getting-source-metadata-today)).
:::

## Available connectors

| Connector | ATTACH name | Reaches the source through | Packages |
| --- | --- | --- | --- |
| [PostgreSQL](./connectors/postgresql.md) | `postgresql` | The Apache Arrow ADBC PostgreSQL driver, included in the package | All platforms |
| [MySQL](./connectors/mysql.md) | `mysql` | The ADBC Driver Foundry MySQL driver, included in the package | All platforms |
| [SQL Server](./connectors/sqlserver.md) | `sqlserver-odbc` | The Microsoft ODBC Driver 18 for SQL Server, which you fetch after accepting its license | Linux only |
| [Oracle](./connectors/oracle.md) | `oracle` | The Oracle Instant Client ODBC driver, which you install | None yet |
| [Salesforce](./connectors/salesforce.md) | `salesforce` | The Salesforce REST API, with OAuth 2.0 | All platforms |
| [DynamoDB](./connectors/dynamodb.md) | `dynamodb` | The AWS SDK for Rust, built into the library | All platforms |
| [Databricks](./connectors/databricks.md) | `databricks` | The ADBC Driver Foundry Databricks driver, included in the package | All platforms |

The packages are built for `osx_arm64`, `linux_amd64`, and `linux_arm64`
([Getting started](./guide/getting-started.md)). The Oracle connector is in
none of them yet ([Oracle](./connectors/oracle.md)).

## What every connector provides

- **Analytics types.** Each source type that a connector maps becomes one
  [Analytics type](./guide/analytics-types.md), with one meaning for its
  values and comparisons, whatever the source.
- **Source metadata.** Along with the data, a connector returns what the
  source declares about each table, such as comments, keys, and view
  definitions ([Source metadata](./guide/source-metadata.md)).
- **Pushdown.** A connector runs filters and column selections at the source
  when the source evaluates them with the same meaning. A pushdown never
  changes the rows a query returns. When a source holds values the connector
  cannot read, whether a query fails can depend on where its filter runs; each
  connector's page notes these values ([Pushdown](./guide/pushdown.md)).

Each connector's page lists its connection options, requirements, type
mapping, source metadata, pushdown, known limitations, and the versions it is
tested with.

## Why use these connectors

Compared with connectors built into one query engine:

- **The same types and comparisons in every engine.** One connector decides
  each column's [Analytics type](./guide/analytics-types.md), so a column has
  the same type and comparison rules whichever engine reads it.
- **Filters at the source only when the source agrees.** A filter runs at the
  source only when the source compares values the same way as the Analytics
  types; otherwise it runs in the engine
  ([Pushdown](./guide/pushdown.md)). For example, Salesforce compares text
  fields ignoring case, so `LastName = 'Smith'` would also match `SMITH`
  there. The Salesforce connector keeps that filter in the engine, where it
  matches only `Smith`
  ([Salesforce types](./connectors/salesforce.md#types)).
- **The source's declared metadata.** Each connector also returns what the
  source declares about each table, such as comments, keys, and view
  definitions.

Compared with metadata catalogs that collect metadata separately:

- **From the same connector that reads the data.** The source metadata and
  the column types the data is read with come from one connector, which
  derives the types from that metadata.
- **Deterministic and published.** The same source state gives the same
  document from the same connector version, and each connector publishes the
  JSON Schema of its documents.
- **Comparable over time.** A document can be compared with a later one for
  the same table to find what changed at the source
  ([Source metadata](./guide/source-metadata.md)).
