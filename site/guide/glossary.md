# Glossary

Short definitions of the terms these pages use. Each entry links to the page
that explains the term.

## Sources and their data

### Data Source

One source you configure with connection options, such as one PostgreSQL
database or one Salesforce org. The DuckDB extension attaches each Data Source
as one catalog, and so does the Spark adapter. See
[Using with DuckDB](./duckdb.md#attaching-a-data-source) and
[Configuring a catalog](./spark.md#configuring-a-catalog).

### Namespace

A group of tables at the source, identified by the names that lead to it,
such as a PostgreSQL schema. Every Salesforce object is in the one namespace
`sobjects`, and every DynamoDB table in the one namespace `default`. In DuckDB, each namespace is a schema of the attached catalog, and in Spark
a namespace of the catalog. See
[Schemas and tables](./duckdb.md#schemas-and-tables) and
[Namespaces and tables](./spark.md#namespaces-and-tables).

### Analytics type

The type a connector gives each column, from one set of types that every
connector and every engine adapter shares. Each type has one meaning and one
comparison rule, whichever source the value comes from and whichever engine
reads it. See [Analytics types](./analytics-types.md).

### Table metadata

The record a connector returns for each table, in one shape for every
connector: the columns with their Analytics types, keys, and constraints.
Query engines plan and run queries with it. See
[What a connector returns](./source-metadata.md#what-a-connector-returns).

### Source metadata

What the source declares about a table, such as comments, keys, and view
definitions, in the source's own terms. A connector returns it as one JSON
document per table. See [Source metadata](./source-metadata.md).

### Source identifier

A value, separate from the name, that the source uses to refer to the same
table or column, such as a PostgreSQL table OID or a SQL Server `column_id`.
A connector returns one only when the source provides it. Comparing the
table metadata of two reads of a table, with `table_metadata_compare` in the
[C API](./source-metadata.md#calling-the-c-api), uses it to match columns, so
a renamed column is reported as renamed. Without one, columns are matched by
name. See
[Data Source identifiers](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#data-source-identifiers).

### Retryable

Said of an error when sending the same request again, unchanged, may succeed.
Each error kind has a default, and a connector can decide otherwise for a
particular error. See [Error kinds](./duckdb.md#what-fails).

## Components

### Connector

The code that reads one kind of source, such as PostgreSQL or Salesforce. It
reads the source's catalog and data, decides each column's Analytics type,
returns source metadata, and decides which work runs at the source. See
[Connectors](../connectors.md).

### Connector API library

The one native library that contains the connectors and offers them through
a C API. Engine adapters call it, and so can other applications. The package
carries it in `lib/`, and its C header in `include/`. See
[Architecture overview](../architecture.md#components).

### Query engine

The system you run queries in, such as DuckDB or Spark. It reaches connectors through
its engine adapter and runs the work that does not run at the source, such as
joins and aggregation. See [Pushdown](./pushdown.md#what-stays-in-duckdb).

### Engine adapter

The component that connects one query engine to the connector API library. It
offers the engine's work to connectors and maps Analytics types to the
engine's types. The DuckDB extension is the DuckDB adapter, and a jar is the
Spark adapter. See [Using with DuckDB](./duckdb.md),
[Using with Spark](./spark.md), and
[Writing an engine adapter](../architecture/writing-an-adapter.md).

## Query work

### Pushdown

Running part of a query's work at the source, such as a filter or a
projection, so that the source sends fewer rows and columns. A pushdown never
changes the rows a query returns. See [Pushdown](./pushdown.md).

### Projection

Choosing the columns a query reads, as `SELECT id, customer` does. See
[Pushdown](./pushdown.md#what-may-run-at-the-source).

## Standards the connectors use

### Apache Arrow

A columnar format for data. Connectors return the rows they read as Arrow,
typed by the columns' Analytics types.

### ADBC

Arrow Database Connectivity, a driver interface that returns query results as
Arrow. The PostgreSQL and MySQL connectors reach their sources through an
ADBC driver, which the package carries in `adbc-drivers/`.

### ODBC

A driver interface for databases, in which a driver manager loads each
database's driver. The SQL Server connector reaches SQL Server through the
Microsoft ODBC Driver 18 for SQL Server, which you fetch into the package's
`odbc-drivers/` directory. The Oracle connector reaches Oracle Database
through the Oracle Instant Client ODBC driver, which you install. See
[SQL Server](../connectors/sqlserver.md) and [Oracle](../connectors/oracle.md).

### Substrait

A published specification for expressing query plans independently of any
query engine. An engine adapter offers the work of a scan to a connector as a
Substrait plan. See
[How pushdown works](../architecture/pushdown.md#substrait-as-the-interchange).

## Meaning

### Semantic catalog {#semantic-catalog}

A component that gathers what data means. Source metadata is material for
semantic catalogs and AI agents. See [Source metadata](./source-metadata.md).

### Semantic layer

A layer that holds metrics and other definitions that users author over their
data. Source metadata is distinct from it: it holds only what the source
declares. See [Source metadata](./source-metadata.md#what-a-source-declares).

## ScalarDB Analytics

### ScalarDB Analytics

The product the connectors are part of. Its other components use the
connectors to reach data sources: its query engines read through them, its
Physical Catalog stores the table metadata they return, and its Semantic
Catalog receives their source metadata. Through ScalarDB Analytics, its own
authentication and authorization decide what a user sees.

You do not need ScalarDB Analytics to use the connectors. The DuckDB extension
uses them on their own, reading directly from each source with the
credentials you give it. See [Getting started](./getting-started.md).

### Physical Catalog

The ScalarDB Analytics component that stores the table metadata connectors
returned when a Data Source was registered. Query engines browse and plan
with it without contacting the source again. See
[Architecture overview](../architecture.md#components).

### Registration

The ScalarDB Analytics step in which the Physical Catalog stores the table
metadata that connectors return for a Data Source. Query engines then plan
with what was registered. DuckDB users do not perform it: the DuckDB
extension reads table metadata from the source when it first looks up a
table. A connector error may still call a column of that table metadata a
registered column. See
[Caching and stale tables](./duckdb.md#caching-and-stale-tables).

### Semantic Catalog {#semantic-catalog-component}

The ScalarDB Analytics component that receives each table's source metadata
as material for what the data means, which an LLM interprets. See
[Architecture overview](../architecture.md#components).

## DuckDB

### DuckDB secret

A DuckDB object that holds connection options, so that the statement that
uses them carries none. A secret of the `scalardb_analytics_connectors` type
holds one Data Source's connection options. See
[ATTACH with a secret](./duckdb.md#attach-with-a-secret).

### Unsigned extension

A DuckDB extension that is not signed. DuckDB loads one only when unsigned
extensions are allowed. The DuckDB extension of these connectors is unsigned.
See [Loading the extension](./duckdb.md#loading-the-extension).
