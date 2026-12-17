# Architecture overview

This section is for readers who want to see how the connectors work inside, or
to change them: write a connector for a new source, or an adapter for another
query engine.

It gives the mental model and the main flows. The full contract and every
design decision live in the repository's
[developer documentation](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/README.md),
and each section here links to the part it summarizes.

| You want to | Read |
| --- | --- |
| Understand the parts and how a query becomes Arrow rows | This page |
| Know who decides what runs at the source | [How pushdown works](./architecture/pushdown.md) |
| Add a source | [Writing a connector](./architecture/writing-a-connector.md) |
| Add a query engine | [Writing an engine adapter](./architecture/writing-an-adapter.md) |

## The mental model

**One connector interprets each data source.** It reads the source's catalog,
decides each column's Analytics type, and reads rows as Arrow typed by those
Analytics types. No other component reinterprets or casts them.

**Query engines never touch a data source.** An engine reaches connectors
through its adapter, which calls the connector API, a C ABI. The adapter maps
Analytics types to the engine's own types.

```text
  Query engine (DuckDB, ...)                 Physical Catalog
          |                                         |
  Engine adapter (one per engine)                   |
          |                                         |
          +---------- connector API (typed C ABI) --+
                              |
          Connector API library (one per process)
          = connector SDK + the connectors built into it
                              |
          +-- ADBC access ------> ADBC driver ------> data source
          +-- direct access (built into the library) -> data source
```

Adding a data source adds no adapter, and adding a query engine adds no
connector. That is the design behind the claim that one connector serves any
engine. Today the [DuckDB adapter](./guide/duckdb.md) is the one adapter in
the distribution package. A [Spark adapter](./guide/spark.md), built from
the repository, reads Data Sources too, and the developer documentation maps
Trino and DataFusion as future adapter integrations.[^engines]

::: info Why it is arranged this way
Before this design, each engine reached a source through its own path, and the
same column could get a different type per engine. The reasons and the
rejected alternatives are in
[Make one connector interpret each data source](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/make-one-connector-interpret-each-source.md).
:::

## Components

The connectors are part of ScalarDB Analytics, and they serve its other
components. Two of those components receive what connectors return about each
table:

- The **Physical Catalog** stores the table metadata, with each column's
  Analytics type, that connectors returned when a Data Source was registered.
  Engines browse and plan with it without contacting the source again.
- The **Semantic Catalog** receives each table's source metadata as material
  for what the data means, which an LLM interprets.

Both live outside this repository. The packaged DuckDB extension reads table
metadata directly from the connector
([Where an engine gets its catalog](#where-an-engine-gets-its-catalog)) and
does not expose source metadata.

| Component | Where it lives | Responsibility | Does not hold |
| --- | --- | --- | --- |
| Connector | `crates/connectors/<source>` | Reads metadata, decides Analytics types, obtains current source facts for pushdown, builds the remote query, and produces values | Any query engine's native-plan knowledge |
| Connector SDK | `connector-sdk`, `connector-adbc`, `connector-odbc`, `connector-sql` | Behavior that has the same meaning for every connector: Substrait validation, the planning and read flows, the schema check, the table metadata model, cancellation, timeouts, and errors | Knowledge of any particular source |
| Analytics types | `analytics-types` | The shared type model and its conversion to and from Arrow | Source knowledge |
| Connector API library | `connector-api` | The C ABI and header, connectors registered by build feature, the one library a process initializes, and the static information document | Knowledge of any particular source |
| Engine adapter | `adapters/<engine>` | Offers native plan regions as Substrait, adopts or rejects results, and maps Analytics types to engine types | Source semantics and source-query construction |
| Physical Catalog | ScalarDB Analytics, outside this repository | Persists the table metadata connectors returned at registration and serves it for browsing and planning | Type conversion |
| Semantic Catalog | ScalarDB Analytics, outside this repository | Receives each table's source metadata as material for meaning | — |

Source: [Product context](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/architecture.md#product-context)
and [Crate responsibilities](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-sdk.md#crate-responsibilities).

### Where an engine gets its catalog

An engine plans with table metadata, which it reads through one of two paths:

| Path | Source of table metadata | Access control |
| --- | --- | --- |
| Through the Physical Catalog | What the connector returned at registration | ScalarDB Analytics authentication and authorization |
| Directly from the connector | The connector's metadata requests on an open data source | Only the data source's own privileges for the credential |

Both paths serve the same table metadata, so planning does not depend on the
path. The DuckDB adapter implements the direct path and keeps the other
replaceable.[^paths]

## Crate layout

The Rust workspace and the adapters:

```text
crates/analytics-types/   Analytics types and their Arrow representation
crates/connector-sdk/     Source-independent connector processing
crates/connector-adbc/    ADBC access
crates/connector-odbc/    ODBC access
crates/connector-sql/     Processing shared by SQL-speaking sources
crates/connectors/        One crate per connector
crates/connector-api/     The C API and the assembly of connectors
adapters/duckdb/          DuckDB adapter (C++, CMake), outside the Cargo workspace
adapters/spark/           Spark adapter (Java, Gradle), outside the Cargo workspace
```

Dependencies point inward, simplified:

```text
connector-api
   |
   +--> connectors/<source> --+--> connector-sql ---+
   |                          +--> connector-adbc --+
   |                          +--> connector-odbc --+--> connector-sdk --> analytics-types
   +----------------------------------------------->+

adapters/<engine> --> C API of connector-api   (no crate dependency)
```

- Connector crates do not depend on one another. What two connectors need
  belongs in an SDK crate.
- Shared crates never depend on a connector or on `connector-api`.
- `connector-api` calls connectors only through the connector trait.
- Native libraries stay out of the SDK and connector crates, except the ODBC
  driver manager that `connector-odbc` links.

The full rules are in
[Dependency rules](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-sdk.md#dependency-rules).

## From an engine query to Arrow rows

One query against an attached table, end to end:

```text
 1. Engine looks up the table      adapter returns table metadata (Analytics types)
 2. Engine optimizer plans         adapter offers the scan region as a Substrait plan
 3. plan_pushdown                  SDK validates; connector loads source facts,
                                   splits work into remote and local plans,
                                   and generates the remote query
 4. Adapter adopts or rejects      checks it can install the result; else keeps
                                   the native plan unchanged
 5. read_start                     returns a stream; nothing is sent yet
 6. First pull                     schema check against the source, then the
                                   remote query is sent
 7. Arrow batches                  converted by the connector to the planned
                                   Analytics types
 8. Adapter                        maps Analytics types to engine types and runs
                                   the local plan, if any
```

Steps 2 to 4 are pushdown planning, covered in
[How pushdown works](./architecture/pushdown.md). The detailed flow is in
[Connector flow](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/architecture.md#connector-flow).

A column's type passes through four type systems, and each boundary has one
owner:

```text
Data Source type  --(connector's type mapping)-->  Analytics type
Analytics type    --(analytics-types)--------->    Arrow type
Arrow type        --(adapter's mapping table)-->   Query engine type
```

A schema appears at three points, each with its own role:

| Point | Where the schema comes from | Role |
| --- | --- | --- |
| Planning | The table metadata the engine plans with | Plan without contacting the source |
| Read start | The Analytics types the connector derives now | Compared with the planned types by the schema check |
| Read | The values the connector returns | Consistent with the schema, because one component decided both |

::: tip Stale registrations
If the source changed after registration, the schema check fails the read with
`schema mismatch` or `does not exist` instead of casting the difference away.
See [Schema check](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#schema-check).
:::

## Two kinds of metadata

For each table it reads, a connector returns two layers:

| | Table metadata | Source metadata |
| --- | --- | --- |
| What it is | The source-independent subset the contract defines: names, ordinals, nullability, Data Source types, Analytics types, constraints | What the connector read about the table, such as comments and view definitions, in a shape the connector defines |
| Form | Typed C structures | A JSON document; each connector publishes its JSON Schema in the static information |
| Same shape across connectors | Yes | No |
| Main receiver | The Physical Catalog, to plan and run queries | The Semantic Catalog, as material for meaning |

The connector derives table metadata from source metadata and the data
source's mapping options, so table metadata states nothing the source
metadata does not.

Information a connector uses only to decide how to execute, such as a
column's collation for pushdown, is in neither layer. The connector reads it
from the source when it plans.

Receivers detect source changes by passing stored and new metadata to the
library's comparison, which reports only differences it observed on both
sides.[^compare]

For what source metadata holds per connector, see
[Source metadata](./guide/source-metadata.md). The contract is in
[Table metadata](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#table-metadata)
and
[Comparing table metadata](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#comparing-table-metadata).

## How sources are reached

The part of a connector that reads the catalog, sends queries, and receives
Arrow is its Data Source access. It takes one of two forms:

| Form | How it works | Connectors today |
| --- | --- | --- |
| ADBC access | Goes through an ADBC driver, a separate artifact the library loads at run time | PostgreSQL, MySQL |
| Direct access | Code built into the library reads the source | Salesforce, through its REST API client; DynamoDB, through the AWS SDK for Rust |
| Direct access through ODBC | The connector calls the ODBC driver manager through `connector-odbc`; the source's ODBC driver stays outside the library | SQL Server through ODBC, Oracle |

In every form the connector alone decides types; the driver or reader only
carries the source's data. Which form a new source uses is covered in
[Writing a connector](./architecture/writing-a-connector.md#step-2-choose-how-to-reach-the-source).

::: details Why ODBC goes through direct access
An ADBC driver in front of ODBC would add a second loader, hide the ODBC
column descriptions and catalog functions the connector needs, and lose
error details. See
[Reach ODBC sources through direct access](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/reach-odbc-sources-through-direct-access.md).
:::

## Key design decisions

Each decision has its own record under
[`docs/design`](https://github.com/scalar-labs/scalardb-analytics-connectors/tree/main/docs/design).

| Decision | In short |
| --- | --- |
| [Make one connector interpret each data source](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/make-one-connector-interpret-each-source.md) | One component decides types and produces values, so a column has the same type in every engine and registered types match readable values. |
| [Model Analytics types as one federation type system](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/model-analytics-types-as-one-system.md) | Types such as Int, Text, Uuid, and Enum are peers in one system; Arrow storage details stay at the Arrow boundary. |
| [Expose a typed C ABI instead of ADBC](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/expose-a-typed-c-abi-instead-of-adbc.md) | Connectors accept no SQL text, and their requests and metadata do not fit ADBC's functions; a typed API states the agreements once. ADBC stays one form of source access. |
| [Separate interchange and planning representations](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/separate-interchange-and-planning-representations.md) | Substrait crosses the boundary; planning works on a strictly typed internal `LogicalPlan`. |
| [Resolve pushdown parameters before the connector](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/resolve-pushdown-parameters-before-the-connector.md) | Adapters turn runtime parameters into typed literals; connectors build one non-parameterized query. |
| [Reach ODBC sources through direct access](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/reach-odbc-sources-through-direct-access.md) | ODBC connectors call the ODBC driver manager directly rather than through an ADBC driver. |
| [Compare table metadata in the library](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/compare-table-metadata-in-the-library.md) | One comparison serves every receiver, so the same source change is reported the same way to each. |
| [Transfer ADBC query resources to blocking polls](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/transfer-adbc-query-resources-to-blocking-polls.md) | An internal concurrency decision in the ADBC query stream: a blocking source call owns its resources while it runs. |
| [Version the repository with semantic versioning](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/versioning.md) | One semantic version for every crate, the library, and the DuckDB adapter, so future SDK users and separately updated adapters can read compatibility from it. |

[^engines]: The planner hooks of each engine are compared in [Expected Query Engine extension points](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/query-engine-pushdown.md#expected-query-engine-extension-points).

[^paths]: How a product deployment positions the direct path, which bypasses ScalarDB Analytics access control, is not decided in the developer documentation. See [Catalog paths](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/architecture.md#catalog-paths).

[^compare]: Table metadata has one shape, so the SDK compares it without a connector. Source metadata has its connector's shape, so the library restores both documents with that connector and compares them as JSON.
