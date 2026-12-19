# Writing a connector

A connector makes one kind of data source available to every engine adapter.
This guide walks through building one, in the order the developer
documentation prescribes, and points to the SDK pieces each step builds on.

::: tip The full conventions
This page is a guide. The binding conventions are in
[Connector implementation conventions](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md),
and what a connector promises its callers is in the
[connector contract](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md).
:::

## What a connector provides

A connector has two capabilities, and the SDK handles everything that has the
same meaning for every source:

| Capability | You write | The SDK provides |
| --- | --- | --- |
| Metadata retrieval | Catalog reading, the source metadata type, the type mapping, and how constraints, identifiers, and missing information are read | The table metadata model, deterministic ordering, completeness, comparison, cancellation, and deadlines |
| Data read | Source facts for planning, rewrite rules with their safety guards, remote query generation and execution, and converting the source's output | Substrait validation, the planning flow, the decomposition checks, the schema check, cancellation, and deadlines |
| Calling conventions | Mapping connection options to driver options, fixed settings, and classifying source-specific error codes | Timeouts, the error structure, and credential handling; with ADBC access, loading and version-checking the driver |

The rule behind the split: whatever must mean the same for every connector
belongs in the SDK, and whatever needs source knowledge belongs in the
connector.[^division]

A connector needs no change to the SDK crates, the contract, or
`analytics-types`. If you find the SDK lacks something it should have, that is
fed back to the SDK as a change of its own, not worked around inside the
connector.

## Before you start

Two decisions come before any code:

- **The type mapping** (step 1), including registering any new
  extension-encoded type in the Analytics type model. It is a decision about
  the product's type system, recorded in the issue tracker and reviewed on its
  own before the connector is written.
- **The form of Data Source access** (step 2), and with ADBC access, the
  driver.

Anything else the documents leave to the connector, such as its coverage, is
recorded as an explicit decision in the issue tracker rather than settled
while writing code.[^before]

## Step 1: Decide the type mapping

A type mapping is a table of rules from Data Source types to Analytics types.
There is one per connector, and it fixes where Data Source types are read
from, because the same type is spelled differently depending on how it is
read.

| Rule | Why |
| --- | --- |
| Read Data Source types from the origin the mapping names, never from ADBC `GetObjects` or a client library's metadata API | Those report types by the driver's rules |
| Map to the Analytics type whose Arrow encoding the source's values naturally have | An unsigned integer maps to the unsigned integer of the same width, not a wider type |
| Cover a rule only if values convert without change and the conformance tests pass for it | Value-changing conversions would cast differences away |
| Never drop a column | A column that cannot be mapped is returned as unsupported, with its Data Source type and the reason. The engine adapter decides how to show it: the DuckDB adapter leaves it out of `SELECT *` and lists it in the table comment ([Columns without an Analytics type](../guide/duckdb.md#columns-without-an-analytics-type)) |
| Record how the source compares each type differently from the Analytics comparison, and which comparisons run at the source | This drives what pushdown can do ([How pushdown works](./pushdown.md#how-comparison-rules-decide-what-runs-at-the-source)) |

A connector also fixes the session settings and driver options that change how
types and values are produced, such as the time zone. Callers cannot override
them, and changing one raises the connector's version.

See [Type mappings and coverage](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#type-mappings-and-coverage),
[Types and values](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#types-and-values),
and [Analytics types](../guide/analytics-types.md).

## Step 2: Choose how to reach the source

The form is chosen from the source's nature, in this order:

1. **The source needs a native dependency** (a system library or a vendor's
   prebuilt client): use **ADBC access**, so the native code stays in the
   driver, outside the library.
2. **Its protocol returns self-describing typed results**, as RDBMSs, data
   warehouses, OLAP engines, and external query engines do: use **ADBC
   access**.
3. **Its results cannot be typed without its catalog, or it has no server**,
   as with files and table formats, SaaS and REST APIs, and streams: use
   **direct access**.

| Form | What you supply | Example |
| --- | --- | --- |
| ADBC access, existing driver | The driver choice, its tested version range, and fixed options | PostgreSQL, MySQL, Databricks |
| ADBC access, own driver | A driver under `adbc-drivers/<source>`, built with `adbc_core` and `adbc_ffi`, that only connects, runs queries, returns Arrow, cancels, and reports errors | — |
| Direct access | Reader crates or a client, pinned in the connector crate, read from inside the connector's components | Salesforce, DynamoDB |
| Direct access through ODBC | The ODBC driver and the libraries it needs, through `connector-odbc` | SQL Server through ODBC, Oracle |

::: info ODBC is an exception to the native-dependency rule
`connector-odbc` links the ODBC driver manager, the one native library in the
SDK. The source's ODBC driver stays outside the library. See
[Reach ODBC sources through direct access](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/reach-odbc-sources-through-direct-access.md).
:::

::: details When an existing ADBC driver is usable
An existing driver is used when, for each mapping rule, its values convert to
the Analytics type without changing them (rules that fail fall outside
coverage, and their number is acceptable), and when it and the native
libraries it uses are acceptable dependencies: their placement, license,
behavior (fixed settings, cancellation at the source, secrets kept out of
logs), and identifiable versions. ADBC access requires ADBC API 1.1.0 or
later. See
[Choosing Data Source access and ADBC drivers](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#choosing-data-source-access-and-adbc-drivers)
and
[Which dependencies a connector may use](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#which-dependencies-a-connector-may-use).
:::

## Step 3: Implement the connector crate

Create `crates/connectors/<source>` and implement the SDK's `Connector` trait.
Everything a connector decides is Rust code and constant tables in its crate;
there is no separate definition file.

### The SDK pieces you build on

The `Connector` trait names the components a connector is built from:

| Component | Answers |
| --- | --- |
| `Access` | How the data source is reached |
| `Catalog` | How metadata requests are answered; its `Table` type is the source metadata |
| `Planner` | Which facts an offered plan needs, which rewrite rules apply, and how the remote query is generated |
| `Executor` | How a generated query is sent |
| `ErrorHandler` | How source error codes are classified and diagnostics redacted |
| `Query` | The connector's own query type, shared by planner and executor |
| `Settings` | Options the connector interprets itself, such as a mapping option |

The SDK provides the flows on top: `plan`, `read`, and `classify`. Shared
layers supply components for you when you declare what they need:

| Your source | Implement | You get |
| --- | --- | --- |
| Speaks SQL, through ADBC | `AdbcConnector` and `SqlConnector` | Access, catalog, planner, and executor from `connector-adbc` and `connector-sql`; you write catalog queries, semantic decisions, and the SQL dialect |
| Speaks SQL, through ODBC | `OdbcConnector` and `SqlConnector` | Access from `connector-odbc`, the SQL-family components from `connector-sql` |
| ADBC, but not SQL | `AdbcConnector` | Access; you write catalog, planner, and executor |
| Direct access | `Connector` alone | Nothing beyond the SDK flows; you write every component |

The trait and its flows are in
[Connector trait](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-sdk.md#connector-trait).

### Where each part lives

The PostgreSQL connector shows where each part goes. It is a reference for
placement, not a template: its contents come from PostgreSQL's behavior.

| Part | Written as | In PostgreSQL |
| --- | --- | --- |
| Name, version, options, secrets | Values in `Connector::descriptor` | `lib.rs` |
| Driver and supported versions | A `DriverRequirement` constant | `lib.rs` |
| Catalog queries | SQL constants run through `CatalogReads` | `catalog/listing.rs`, `catalog/table_metadata.rs` |
| Source metadata | A serializable document type, and `derive_table_metadata` | `catalog/source_metadata.rs` |
| Type mapping | A `match` from the parsed Data Source type | `catalog/type_mapping.rs` |
| Driver output conversion | A table of driver Arrow type and building block per rule | `driver_output.rs` |
| SQL spelling | `SqlDialect` code | `dialect.rs` |
| Planning facts and guards | Code that decides, per expression, whether the source evaluates it with the same meaning | `pushdown.rs` |
| Error codes and redaction | A `match` in `ErrorHandler::classify`, and `redact` | `error_handler.rs` |

The full table is in
[What a connector writes](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#what-a-connector-writes).

### Source metadata

Source metadata is the connector's own document of what it read about a
table. You are responsible for its shape:

- Shape it by the concepts its readers use, not by the catalog's rows.
- Carry what states a table's meaning, such as comments and view definitions,
  but not the data source's settings.
- Derive `JsonSchema` and document every field whose meaning is not evident:
  the rustdoc becomes the descriptions of the JSON Schema the library
  publishes.
- Derive table metadata from it with `derive_table_metadata`, so table
  metadata states nothing the document does not.

You also decide when metadata is incomplete. A connector must know whether
its catalog silently omits objects the credential cannot see; that decides
between "does not exist" and "not found".[^missing]

### Pushdown

Your `Planner` loads the facts an offered plan needs, supplies an ordered set
of rewrite rules, and generates the remote query. Keep these in mind:

- Decide from current facts, such as type, collation, and character set, not
  from an operator/type table alone. An overlooked fact must prevent the
  rewrite.
- One read request becomes one query to the source.
- Literals are rendered by the dialect into one non-parameterized query, and
  that query text never appears in logs or errors, because it contains values.

See [How pushdown works](./pushdown.md) and
[Reading data](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#reading-data).

## Step 4: Fill the descriptor

`ConnectorDescriptor` holds the name, version, the systems it handles, the
accepted connection options (with which are secret and required), the form of
Data Source access, and with ADBC access the driver. The library publishes it
as [static information](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#static-information),
which applications use to build registration settings and hide secrets.

## Step 5: Pass the conformance suite

A connector shows it meets the contract by passing the conformance suite,
which `connector-sdk` provides behind its `conformance` feature. The suite
knows no connector; you supply a fixture in `crates/connectors/<source>/tests`.

| The fixture holds | For |
| --- | --- |
| A procedure that prepares the source, run against a container | Tables, types, and values to test |
| Metadata requests with their expected results | Type mapping, names, constraints, missing information |
| Read cases with their planning outcome and expected rows or error | Pushdown: fully remote, with local work, or unsupported |
| Source changes between planning and reading, and failing requests | Schema check and errors |
| Source-side operations the contract cannot perform | Cancellation and timeouts that stop the query at the source |

The suite covers each rewrite rule with values whose comparison meaning
varies, such as trailing spaces, letter case, accents, and character sets. It
also checks that no error reveals a secret option or a filter's string
literal.

::: details What the suite does not test
The suite calls the connector through the SDK runtime, not through the C ABI.
Behavior that does not depend on the connector, such as release order and
C structure conversion, is tested once in the SDK, `connector-adbc`, and
`connector-api`. What happens to a plan inside an engine is tested by each
adapter's integration suite. See
[Tests](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#tests).
:::

::: warning Known deviations
A behavior the connector does not yet meet is stated in its fixture as a known
deviation and recorded in its README's known limitations. The suite checks the
deviating behavior and fails once the connector meets the contract, so the fix
updates both.
:::

## Step 6: Document the connector

Each connector's README follows the
[README template](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/crates/connectors/README.md#readme-template),
so connectors can be compared and checked against their fixtures:

| Section | Records |
| --- | --- |
| Data Source access | Driver or reader crates, connection options, fixed settings |
| Dependencies | Everything beyond the library, whether it ships, and tested versions |
| Source metadata | What the document holds, where each item comes from, and an example |
| Type mapping | The mapping, how the source compares differently, and what runs remotely |
| Coverage | Rules not covered, and values that are `data` errors |
| Pushdown | Offered work and when it runs remotely |
| Known limitations | The fixture's known deviations |
| Compatibility | Source, driver, dependency, and platform versions that passed |
| Tests | What the tests need and how to run them |

The documentation site also has a page for each connector under
[Connectors](../connectors.md).[^site]

## Step 7: Register it in the library

In `connector-api`, add the connector as an optional dependency with a
feature of the same name, and one entry behind that feature in
`registry::built_in_connectors`. That is the only change there; the C ABI and
its callers do not change.

Then make its driver available to the development shell. The repository's
Nix flake defines that shell, which provides the toolchain and the drivers the
tests use; enter it with `nix develop`
([README](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/README.md#development)):

- With ADBC access, put the driver in `ADBC_DRIVER_DIRECTORY` in `flake.nix`.
- With ODBC access, put the ODBC driver in `ODBC_DRIVER_DIRECTORY` at the path
  `OdbcConnector::DRIVER` names, with its libraries at the paths
  `OdbcConnector::DRIVER_LIBRARIES` names.

Finally, run the dependency policy check. It fails on crates that build
native code, on a connector that loads ADBC drivers itself, and on licenses
outside the allowed list:

```sh
nix develop --command cargo deny check bans licenses
```

Dependencies that ship in the distribution package are declared in
`packaging/dependencies.json`. See
[Connector dependencies](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#connector-dependencies)
and
[Dependency policy check](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#dependency-policy-check).

[^division]: See [Division of processing](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-sdk.md#division-of-processing).

[^before]: See [Before starting](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#before-starting).

[^missing]: See [Reading the catalog](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#reading-the-catalog) and [Missing information](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#missing-information).

[^site]: For user-facing content, the site's pages are the source of truth; the connector READMEs remain, so the two overlap for now.
