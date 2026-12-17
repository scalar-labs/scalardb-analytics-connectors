# Writing an engine adapter

An engine adapter connects one query engine to every connector. It lives
under `adapters/<engine>`, in the engine's language, and depends only on the
C API of the connector API library. The DuckDB adapter is the one adapter
in the distribution package today, and this page uses it as the worked
example. A [Spark adapter](../guide/spark.md) is in development.

::: tip The full conventions
This page is a guide. The binding conventions are in
[Query Engine adapter implementation conventions](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/adapter-implementation.md),
and the adapter's role in pushdown is in
[Query Engine pushdown adapters](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/query-engine-pushdown.md).
Read [How pushdown works](./pushdown.md) first.
:::

## What an adapter does

| An adapter | It does not |
| --- | --- |
| Exposes data sources as engine catalogs, from table metadata | Interpret source names or catalogs |
| Recognizes native plan regions and offers each as a complete Substrait plan | Construct SQL or decide what is safe at the source |
| Lowers each returned local plan to native operators, or rejects the proposal | Report its lowering limits to the connector |
| Installs an adoptable result atomically | Leave half-adopted state behind |
| Maps every Analytics type to an engine type, with the loss of each mapping | Reinterpret or cast values |

```text
 Engine planner ---> adapter ---> plan_pushdown ---> connector
                       |   <--- remote + local plans
                       |  lowers local plan, adopts or rejects
 Engine executor <--- adapter <--- Arrow stream <--- read_start
                  maps Analytics types to engine types,
                  runs the local plan
```

## The C API

The C API is declared in
`crates/connector-api/include/scalardb_analytics_connector.h`. The library
exports one symbol, `scalardb_analytics_connector_api`, which returns a table
of every other function. The header's opening comment states the conventions
for errors, text, bytes, input copies, and timeouts.

The functions an adapter uses, by unit:

| Unit | Functions |
| --- | --- |
| Library | `library_initialize`, `library_shutdown`, `library_is_initialized` |
| Data source and session | Open and close a data source (with a connector name, options, and a connection timeout); open and close a session |
| Metadata | `namespace_list`, `table_list`, `table_metadata` |
| Planning | `plan_pushdown`; `pushdown_result_is_planned`, `pushdown_result_unsupported_reason`, `pushdown_result_remote_plan`, `pushdown_result_local_plan`, `pushdown_result_remote_execution`; `pushdown_result_free` |
| Reading | `read_start`, `operation_error`, `operation_cancel` |
| Remote execution | `remote_execution_encode`, `remote_execution_restore`, `remote_execution_free`, `owned_bytes_free` |

The full function list is in
[Functions](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#functions).

### Who owns the library

Exactly one component in a process initializes the library and shuts it
down. An adapter therefore has two entry points:

| Entry point | Used when | Initializes the library |
| --- | --- | --- |
| Plugin | The engine loads the adapter | Yes, unless `library_is_initialized` says another caller already did |
| Embedding | An application embeds the engine and owns the library | Never |

The plugin entry checks first because an application running the engine
through a binding that only loads plugins, such as a JDBC or Python driver,
can reach only that entry.[^units]

### Sessions

- Open one data source per registered data source, and as many sessions as
  you need concurrent planning calls and reads.
- A session serves one call at a time. Planning on a session whose read
  stream is still open returns `invalid state`, so plan on another session.
- Use a session, its operations, and its streams from one thread at a time.
  Only `operation_cancel` may be called from any thread.
- Release children before parents: streams and operations, then sessions,
  then data sources.

### Planning and reading

One optimizer attempt for one region is one planning call:

```text
plan_pushdown(session, offered plan bytes) -> pushdown result
  pushdown_result_is_planned
    false: pushdown_result_unsupported_reason        keep the native plan
    true:  pushdown_result_remote_plan                Substrait bytes
           pushdown_result_local_plan                 absent for complete pushdown
           pushdown_result_remote_execution           keep it if you adopt
pushdown_result_free
```

Decode the plan bytes before freeing the result; they are borrowed from it.
The remote execution handle is independent, and you free it with
`remote_execution_free` when you reject the proposal or drop the scan state
that holds it.

`Unsupported` and errors both leave the native plan unchanged. An
`invalid request` means the offered plan is outside the contract, which is an
adapter defect.

`read_start` takes a session, the remote execution, and a timeout, and returns
an operation and an `ArrowArrayStream`. The query is sent at the first pull,
and the timeout counts from there. When a pull fails, retrieve the structured
error with `operation_error` before closing the operation.

::: details Planning and executing in different processes
When the engine plans on a coordinator and reads on workers, encode the
adopted remote execution with `remote_execution_encode`, carry the bytes as a
field of the class the engine serializes, such as a Spark input partition or
a Trino split, and restore them with `remote_execution_restore` on the
worker's own session. The bytes are opaque and valid only for the same
library version. See
[Execution in another process](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/adapter-implementation.md#execution-in-another-process).
:::

## Building offered plans

Build plans with your language's Substrait library. The accepted profile is in
[Read request representation](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#read-request-representation);
these conventions decide how a native region becomes a plan:

| Convention | Meaning |
| --- | --- |
| One region, one complete request | Read, filter, and projection presented together are offered as one plan; alternative regions or join topologies are separate requests |
| Copy the binding | `namedTable` is the table's name path exactly as its table metadata returns it, never built from the user's spelling |
| Base schema from table metadata | The Analytics types and nullability of the table; a region that uses an unsupported column is not offered |
| Explicit operators | Scan-local filters and columns become `FilterRel` and `ProjectRel` above a bare `ReadRel` |
| Only representable semantics | Resolve parameters to literals first; a condition Substrait cannot express stays in the engine |
| Unknown functions stay local | A native function outside the profile may be declared under its own URI, but then you must be able to lower it in the local plan |

## Adopting a result

The remote plan describes work the connector runs; you do not lower it. You
check that its output matches the columns the native plan expects. When a
local plan exists, you replace its `RemoteResult` leaf with the remote read
and lower it to native operators.

The local plan need not be a literal remainder of the offered plan. If any
part of it cannot be lowered, reject the whole proposal and free its remote
execution.

::: warning Adoption is atomic
Check and lower everything before you change native state. A rejected
proposal, `Unsupported`, or an error must leave the native plan exactly as it
was.
:::

## Mapping Analytics types to engine types

An adapter holds one mapping table keyed by Analytics type. For each type it
states:

- the engine type and the loss of that mapping;
- the comparisons the adapter offers between two operands of the type; and
- how the engine's comparison differs from the Analytics comparison.

The table covers every Analytics type the library can return. An
extension-encoded type arrives as its Arrow storage type with
`ARROW:extension:name`; identify it by that name, because storage alone cannot
tell `Uuid` from `Text`.

When a stream's schema differs from the planned types, conversion fails and
so does the query. That happens after the connector's schema check passed, so
it is a connector defect, not a stale registration.[^types]

## How planner hooks differ across engines

The request and result model is shared, but each engine exposes a different
hook for offering regions and installing results:

| Engine | Standard hook | Consequence |
| --- | --- | --- |
| Spark | Data Source V2 `ScanBuilder` mix-ins, with operator-specific callbacks | The adapter accumulates callback state into complete requests. Arbitrary local work and join replacement need a Catalyst optimizer integration. |
| Trino | `ConnectorMetadata.applyFilter`, `applyProjection`, `applyAggregation`, `applyJoin` | A table handle can hold the adopted remote state. Results whose local plan the SPI result cannot represent are discarded. Calls are iterative. |
| DataFusion | `TableProvider::scan` with projection, filters, and limit | Scan-local requests fit. Aggregation and joins need a custom optimizer rule. |
| DuckDB | Table functions with projected columns and pushed filters | Scan-local projection and filter fit. Aggregation, joins, and arbitrary local plans need an optimizer extension. |

The DuckDB row is implemented, and the Spark row for filters and columns on
one table; the rest are future integration requirements. Source:
[Expected Query Engine extension points](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/query-engine-pushdown.md#expected-query-engine-extension-points).

## Worked example: the DuckDB adapter

The DuckDB adapter is a C++ DuckDB extension built with CMake against DuckDB
v1.5.6. Its README records what is specific to DuckDB; the highlights are
below. For using it, see [Using with DuckDB](../guide/duckdb.md).

### Catalogs

Each data source attaches as one read-only DuckDB catalog. The adapter reads
table metadata through a replaceable `CatalogSource`:

| Part | Role |
| --- | --- |
| `CatalogSource` | Lists namespaces and tables, and describes one of them |
| `ConnectorCatalogSource` | The direct path, over `namespace_list`, `table_list`, and `table_metadata` |
| `CreateCatalog` | Builds the DuckDB catalog of one data source from any catalog source |

A component holding registered metadata, such as a Physical Catalog client,
implements `CatalogSource` and depends on the adapter, not the reverse.

### Planning a scan

DuckDB's filter pushdown optimizer calls the scan's `pushdown_complex_filter`.
At the first call, the adapter tries up to two complete requests:

```text
pushdown_complex_filter(filters)
  request 1: ReadRel -> FilterRel(expressible filters) -> ProjectRel(columns)
    adoptable: record the result in the scan and remove the covered filters
  request 2: ReadRel -> ProjectRel(columns), every filter left in DuckDB
    adoptable: record the result
  neither:   nothing changes; the scan fails at execution with the reasons
```

A filter DuckDB cannot express in Substrait, such as one calling a DuckDB
function, stays in DuckDB. A comparison is expressed only when the type
mapping offers it for its operands' type. Adoption changes the scan's bind
data and DuckDB's filter list together.

At execution, the scan starts a read of the adopted remote execution, checks
the stream's Arrow schema against the planned remote output, converts batches
with DuckDB's Arrow reader, and evaluates the local filter and projection.

### Type mapping, in excerpt

| Analytics type | DuckDB type | Offered | Note |
| --- | --- | --- | --- |
| Text | VARCHAR | Equality and ordering | A collated comparison is not offered |
| Time | TIME | Equality and ordering | A comparison with `24:00:00` is not offered |
| Interval | INTERVAL | None | DuckDB treats 1 month as equal to 30 days |
| Uuid | UUID | Equality | Lossless |
| TimeWithTimeZone | VARCHAR | Equality | DuckDB's TIMETZ compares instants, not time and zone |

The full table, with the loss of each mapping, is in the
[DuckDB adapter README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/adapters/duckdb/README.md#type-mapping).

::: details Entry points in DuckDB
The loadable extension initializes the library when DuckDB loads it, unless
another caller already has, and never shuts it down, because DuckDB does not
unload extensions. It reads the driver directories from environment variables
rather than DuckDB settings, so no SQL user can make the process load a native
library. An application that embeds DuckDB through its C++ API uses
`Register` from `scalardb_analytics_duckdb.hpp` instead, which leaves the
library's lifecycle alone. See
[Entry points](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/adapters/duckdb/README.md#entry-points).
:::

## Testing

**Plan construction.** Pass every plan shape the adapter builds to
`plan_pushdown`. The library validates each offered plan, so a plan that does
not return `invalid request` meets the profile; there is no separate
validator. A library built with the `connector-api` feature `test-connector`
includes the SDK's in-memory connector, which plans without a data source.

**Integration tests.** Run against the pinned engine version and exercise the
native planner boundary.

::: details What the integration suite must cover
- Complete pushdown runs only the remote plan and replaces the native region.
- Partial pushdown converts and runs the local plan over remote output.
- An unlowerable local plan rejects only that proposal, and another request can
  still be adopted.
- Fully-local fallback runs `RemoteResult -> Filter -> Project` without reading
  the table again.
- Connector-introduced columns and expressions are mapped safely.
- Read, projection, and filter that appear together are offered as one region.
- Alternative join shapes become separate requests.
- Unsupported results and errors leave the native plan unchanged.
- Execution uses the adopted remote execution as planned.

Each engine adds a case for its own callbacks. For DuckDB: bind state and the
residual vector roll back together when a multi-expression callback fails
after an earlier expression was accepted. See
[Integration tests](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/adapter-implementation.md#integration-tests).
:::

The DuckDB adapter builds against the library with the connectors its tests
open:

```sh
nix develop --command cargo build -p connector-api --features test-connector,postgresql
nix develop --command cmake -S adapters/duckdb -B target/duckdb-adapter -G Ninja
nix develop --command cmake --build target/duckdb-adapter
nix develop --command ctest --test-dir target/duckdb-adapter --output-on-failure
```

Its README maps each integration item to the case that covers it, and states
which items are not covered or out of scope.[^duckdbtests]

[^units]: See [Units an adapter holds](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/adapter-implementation.md#units-an-adapter-holds).

[^types]: See [Types](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/adapter-implementation.md#types) and [Unexpected types](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/analytics-types.md#unexpected-types).

[^duckdbtests]: See [Building and testing](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/adapters/duckdb/README.md#building-and-testing).
