# Source metadata

Along with the rows, each connector returns what the source declares about a
table: its source-declared semantics. A connector returns them as source
metadata, one JSON document per table.

Source metadata is material for semantic catalogs[^semantic-catalog] and AI
agents, so that they can understand data and combine it across sources.

[^semantic-catalog]: A semantic catalog is a component that gathers what data
    means. In ScalarDB Analytics, the Semantic Catalog is the component that
    receives each table's source metadata as material for meaning, which an
    LLM interprets.

## What a source declares

Each connector reads what its source's catalog states about a table, in the
source's own terms. For example:

| Connector | Source metadata includes |
| --- | --- |
| PostgreSQL | Table and column comments, view definitions, keys and CHECK constraints, defaults, identity and generated columns, and the types columns use, such as domains and enums |
| MySQL | Table and column comments, view definitions, keys and CHECK constraints, character sets and collations, defaults, `AUTO_INCREMENT`, and generated columns |
| SQL Server | Table and column descriptions (`MS_Description`), view definitions, keys, filtered unique indexes and CHECK constraints, identity and computed columns, defaults, and alias types |
| Oracle | Table and column comments, view definitions, keys and CHECK constraints, unique indexes, defaults, and identity and virtual columns |
| Salesforce | Object and field labels, whether they are custom, field types, references to other objects, and which fields are unique or external IDs |
| DynamoDB | The key schema and the declared types of key attributes, secondary indexes with their keys and projections, the billing mode, the table class, and stream settings |

Each connector page describes its document in full
([Connectors](../connectors.md)).

::: info Declared meaning, not authored meaning
Source metadata holds only what the source states. It is distinct from a
semantic layer, which holds metrics and other definitions that users author
over their data.
:::

## What a connector returns

For each table it reads, a connector returns two records:

| Record | Shape | Use |
| --- | --- | --- |
| Source metadata | A JSON document in the connector's own shape | Material for meaning, for semantic catalogs and AI agents |
| Table metadata | One shape for every connector: columns with their [Analytics types](./analytics-types.md), keys, and constraints | Planning and running queries |

The connector derives the table metadata from the source metadata, so table
metadata states nothing that the source metadata does not.

The DuckDB extension uses only part of the table metadata: the columns, their
types, and NOT NULL. It creates no keys in DuckDB
([What the catalog carries](./duckdb.md#what-the-catalog-carries)).

### A published JSON Schema

Source metadata has no fixed shape across connectors. Each connector instead
publishes the JSON Schema (draft 2020-12) of its documents, with a description
of each item. Every document the connector returns conforms to it, so a reader
can interpret a document without knowing the connector.

### Deterministic documents

The same source state and connection options give the same document, in the
same order, from the same connector version. Values that change without a
change at the source, such as the time the table was read, are kept outside
the document.

### Comparing two documents

Two documents of one table can be compared to find what changed at the
source. The comparison returns nothing when the documents do not differ.
Otherwise, each difference names its location as a JSON Pointer and carries
the older value, the newer value, or both.

::: details How elements are matched
- Object members are matched by name.
- Array elements are matched by equality, so an inserted or removed element
  does not make the elements after it differ.
- A comparison reports only values observed on both sides. It infers nothing,
  such as a drop or a rename, from what was not observed.
:::

::: warning Documents across connector versions
A document's shape can change between connector versions. A document stored
before such a change cannot be compared with a newly read one, and documents of
different connectors cannot be compared.
:::

## An example

This PostgreSQL table carries a comment, a column comment, and a CHECK
constraint:

```sql
CREATE TABLE filled (
  ...
  quantity small_positive,
  amount integer CONSTRAINT amount_non_negative CHECK (amount >= 0),
  ...
);
COMMENT ON TABLE filled IS 'Order lines';
COMMENT ON COLUMN filled.quantity IS 'Units ordered';
```

An excerpt of its source metadata, read from PostgreSQL 18.6:

```json
{
  "namespace": "metadata_test",
  "name": "filled",
  "kind": "table",
  "comment": "Order lines",
  "columns": [
    {
      "name": "quantity",
      "data_source_type": "metadata_test.small_positive",
      "comment": "Units ordered",
      "value_source": null
    }
  ],
  "checks": [
    { "name": "amount_non_negative", "expression": "(amount >= 0)", "enforced": true, "validated": true }
  ]
}
```

The full table and document are on the
[PostgreSQL connector page](../connectors/postgresql.md).

## Getting source metadata today

::: warning Available through the C API only
Today, source metadata is available only through the C API of the connector
API library. The DuckDB extension does not expose it.
:::

::: tip See it in use
[ScalarDB Analytics Labs](https://github.com/scalar-labs/scalardb-analytics-labs)
builds on these connectors. Its Semantic Catalog is built from their source
metadata together with data checks, registered documents, and a language
model, and its
[agent-loop runbook](https://github.com/scalar-labs/scalardb-analytics-labs/blob/main/examples/agent-loop/README.md)
walks through an AI agent that builds the catalog, has it reviewed, and
answers a business question with cited SQL.
:::

The distribution package includes the C header in its `include/` directory.

| Function | Returns |
| --- | --- |
| `static_information` | A JSON document describing each connector, including the JSON Schema of its source metadata. It can be called before the library is initialized. |
| `table_metadata` | For each requested table that was read, its table metadata and its source metadata: the connector's name and the JSON document |
| `source_metadata_compare` | The differences between two source metadata documents of one table, or none |

### Calling the C API

An application that wants source metadata calls the library in this order.
The [C header](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connector-api/include/scalardb_analytics_connector.h)
gives each function's signature and rules.

1. **Get the function table.** The library exports one function,
   `scalardb_analytics_connector_api`, which returns
   `ScalardbAnalyticsConnectorApi`, the table of every other function.
2. **Initialize the library** once per process with `library_initialize`. Its
   `ScalardbAnalyticsConnectorLibrarySettings` name the directories that ADBC
   and ODBC drivers load from. `library_is_initialized` tells whether another
   component in the process already did this.
3. **Open a Data Source** with `data_source_open`: the connector name, such as
   `postgresql`, its connection options as `ScalardbAnalyticsConnectorOption`
   key and value pairs, and a connection timeout.
4. **Open a session** on it with `session_open`.
5. **Request table metadata** with `table_metadata`, naming each table as a
   `ScalardbAnalyticsConnectorNames` sequence: the namespace's names, then
   the table name. The result holds one `ScalardbAnalyticsConnectorTableRecord`
   per requested table, in request order. A table that was read has
   `table_metadata` and `source_metadata`, which is the connector name and
   the JSON document.
6. **Compare documents** with `source_metadata_compare`, passing a stored
   document and a newly read one. The library stores nothing: the caller
   stores the documents it wants to compare later, and pairs them by table
   name.
7. **Free and close.** Free each result and error with the free function
   named for it, such as `table_metadata_result_free`,
   `source_metadata_differences_free`, and `error_free`. Then call
   `session_close` and `data_source_close`. Call `library_shutdown` only if
   your application initialized the library in step 2, and only after every
   Data Source in the process is closed: shutting down invalidates every
   Data Source that is still open, including other components'. If another
   component initialized the library, leave shutdown to it.

The names in step 5 are the ones DuckDB shows: the namespace is the schema
of the attached catalog, and the table name is the DuckDB table name. In the
PostgreSQL document above, `namespace` and `name` are those two names, so it
describes `pg.metadata_test.filled` in a catalog attached as `pg`.
