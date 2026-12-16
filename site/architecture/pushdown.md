# How pushdown works

Pushdown moves eligible query work, such as a filter, to the data source. This
page explains how the adapter, the connector SDK, and the connector divide
that work between them. For what pushdown does for a query, from a user's
point of view, see [Pushdown](../guide/pushdown.md).

The canonical model is
[Pushdown planning](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md),
with its own
[glossary](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md#glossary).

## The idea in one paragraph

The adapter offers the connector one complete piece of the engine's plan. The
connector rewrites it into a **remote plan**, which the source runs, and an
optional **local plan**, which the engine runs over the remote output.
Together they must mean exactly what the offered plan meant. The adapter then
decides whether it can install that proposal in its engine.

## The lifecycle

```text
 Engine optimizer
   |  native region: a scan with its filters and referenced columns
   v
 ADAPTER    builds a PushdownRequest: one complete offered Substrait plan
   |        (it may build several alternatives for the same region)
   |  plan_pushdown(session, plan)
   v
 SDK        validates the Substrait plan and converts it to a LogicalPlan
 CONNECTOR  loads the source facts this plan needs (may query the source)
 SDK        builds the initial QueryPlan: remote = read the base columns,
            local = all filtering and projection
 SDK        applies the connector's rewrite rules in order
 CONNECTOR  generates the remote query from the final remote plan
 SDK        checks the decomposition, converts the plans back to Substrait
   |
   |  Planned(PlannedPushdown) | Unsupported | error
   v
 ADAPTER    checks the remote output, lowers the local plan to native operators
            -> adopts atomically, or rejects and keeps the native plan
   |
   |  read_start(session, remote execution, timeout)
   v
 CONNECTOR  schema check, then ships the query at the first pull
   |  Arrow batches with the remote output schema
   v
 ENGINE     runs the local plan, if any -> final result
```

Planning and execution are separate phases:

| Phase | Steps | What happens at the source |
| --- | --- | --- |
| Pushdown planning | Query decomposition, then remote query generation | Catalog or capability reads only; the user's data query is not run |
| Pushdown execution | Query shipping, source execution, then the optional local plan | The generated query runs |

Query shipping begins only after the adapter has adopted the planned pushdown.

## Who decides what

| Component | Decides |
| --- | --- |
| Adapter | Which native regions to offer, and as how many alternatives (including join shapes); whether it can install a result |
| Connector SDK | Whether the offered plan is inside the accepted Substrait profile; the order in which planning runs; whether the result is structurally sound |
| Connector | What runs at the source, given current source facts; the remote query; that remote followed by local means the same as the offered plan |
| Query engine | How to run the local plan over the remote output |

Two rules keep these apart:

- **Only the connector authorizes a rewrite.** An adapter never constructs
  source queries or decides that a filter is safe at the source.
- **The adapter never reports its limits to the connector.** If it cannot
  lower a local plan, it rejects that proposal, and may adopt another
  request's result or keep the native plan.

Source: [Ownership](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md#ownership).

## What planning returns

| Result | Meaning |
| --- | --- |
| `Planned`, no local plan | Complete pushdown: the remote output is the final result |
| `Planned`, with a local plan | Partial pushdown: the engine finishes the query over the remote output |
| `Unsupported` | A normal outcome: nothing changes, and the native plan stays |

A planned result carries the remote plan, the optional local plan, and the
**remote execution**: the generated query and the remote output schema.

A local plan reads its input from a reserved `RemoteResult` leaf. The adapter
replaces that leaf with the remote Arrow stream:

```text
remote plan:   Filter(id = 1)            local plan:   Project(name)
                 Read(orders)                            Filter(note = 'x')
                                                           RemoteResult
```

::: details The local plan need not be a remainder of the offered plan
A rewrite may introduce work the offered plan did not have. The developer
documentation's example is a partial `AVG(x)` that runs as remote `SUM(x)`
and `COUNT(x)` with a local division. Today's accepted shape covers read,
filter, and projection only; aggregation, sort, limit, and join rules are not
implemented. See
[Semantic rewrite example](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md#semantic-rewrite-example)
and
[Current subset](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md#current-subset).
:::

### How the connector arrives at a result

Planning starts from a complete plan that does no work at the source beyond
reading the base columns:

```text
remote plan:   Read(all base columns)

local plan:    Project
                 Filter
                   RemoteResult
```

Each of the connector's rewrite rules takes a complete remote/local split and
returns another complete one. A rule that cannot improve the split returns it
unchanged; an error stops planning. So adding a rule changes where work runs,
never the shape of the result.[^rules]

## Substrait as the interchange

Plans cross the connector API as serialized Substrait. Substrait is
language-neutral, so an adapter builds plans with its own language's
Substrait library. Inside the SDK, planning works on `LogicalPlan`, a strictly
typed form of the accepted Substrait semantics. The reasons are in
[Separate interchange and planning representations](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/separate-interchange-and-planning-representations.md).

The accepted profile, in brief:

| Aspect | Rule |
| --- | --- |
| Shape | `RelRoot -> ProjectRel? -> FilterRel? -> ReadRel`, with a bare named-table read |
| Filters and projections | Explicit `FilterRel` and `ProjectRel` operators, never `ReadRel.filter` or `ReadRel.projection` |
| Table binding | The `namedTable` path copied from the table metadata; only the connector interprets it |
| Functions | Comparison (`equal`, `lt`, `is_null`, ...) and Boolean (`and`, `or`, `not`) functions from pinned Substrait extensions |
| Other functions | Accepted, but the operator that contains them stays in the local plan |
| Parameters | None: the adapter resolves them to typed literals first[^params] |
| Extension-encoded types | A Substrait user-defined type `logical`, so `Uuid` and `Text` stay distinct in the plan |

The full profile is in
[Read request representation](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#read-request-representation).

## How comparison rules decide what runs at the source

Whether a filter runs at the source comes down to comparisons. Three rules
meet here.

**1. Each Analytics type defines one comparison.** For example, `Text`
equality compares UTF-8 bytes, so trailing spaces and case count. For `Float`
and `Double`, NaN equals NaN and orders after every other value. `Interval`
has no ordering, and `Array` has no comparison at all. A comparison the type
does not define has no Analytics meaning.

**2. The adapter offers only comparisons with a meaning.** Its mapping table
lists, per Analytics type, the comparisons it offers. An offered comparison
has the Analytics meaning, whatever the engine or source would do on its own.

**3. The connector runs a comparison at the source only when the source
compares the same way.** It decides from the facts it loaded for this
planning call, such as the column's Data Source type, collation, character
set, and session settings. Otherwise the comparison stays in the local plan.

```text
offered comparison, with its Analytics meaning
   |
   +-- does the source compare it the same way, for these facts?
         yes          -> remote plan, rendered into the source query
         no / unknown -> local plan, run by the engine
```

For example, the developer documentation records these PostgreSQL and MySQL
rules:

| Source | Runs at the source | Stays local |
| --- | --- | --- |
| PostgreSQL | Equality on `text` or `character varying` with a deterministic collation, which compares bytes | Ordering on text, since the connector does not render collations; any comparison on `character(n)`, which ignores trailing spaces |
| MySQL | Text comparisons in character set `utf8mb4` under the NO PAD binary collation `utf8mb4_0900_bin` | Text comparisons under `utf8mb4_bin`, which ignores trailing spaces |

Guard tables in a connector list only the combinations known to be safe. A
collation, type, or setting that a guard overlooked must keep the rewrite from
applying.[^superset]

Each connector's page lists, per type, how the source compares differently
and which comparisons run remotely; see [Connectors](../connectors.md).
The rules are in
[Comparison](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/analytics-types.md#comparison),
[Filters and types](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#filters-and-types),
and
[Plan-aware support decisions](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-implementation.md#plan-aware-support-decisions).

## Results stay the same

Every connector must meet one requirement: running the remote plan, then the
local plan, returns the same rows and schema as the offered plan. Moving a
filter to the source never changes the rows a query returns.

Whether a query fails can still depend on where its filter runs, when the
source holds values the connector cannot carry exactly. Such a value is a
`data` error when a read returns it, so a filter that runs at the source can
exclude its row before it is read, while the same filter run locally reads it
first. Each connector page notes these values.

Responsibility for this is placed deliberately:

- **The connector guarantees it**, rule by rule. Each rewrite rule defines its
  own semantic conditions.
- **The SDK checks structure, not meaning.** It asserts that the remote plan
  ends in one table read, that the local plan reads one `RemoteResult` of the
  remote output schema, and that the final schema equals the offered one. A
  violation is a connector bug.
- **The conformance suite tests it** with values whose comparison meaning
  varies, such as trailing spaces, letter case, accents, and character sets.
- **Planning never produces a silently different split.** When a rule cannot
  prove a rewrite, it does nothing, or query generation returns `Unsupported`.

::: warning Found a difference?
If a query returns different rows depending on where a filter runs, that is a
defect. Please
[report it](https://github.com/scalar-labs/scalardb-analytics-connectors/issues).
Whether a query fails can still depend on it when a source holds values that
cannot be read; each connector's page notes where this applies.
:::

::: info Facts are taken at planning time
The source facts used to decide a rewrite, such as a collation, are treated as
unchanged when the planned query runs; the connector does not check them
again at execution. See
[Read request](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#read-request).
:::

## Two practical consequences

**Planning can do I/O.** A connector may query the source's catalog from
inside the engine's optimizer callback, because the facts it needs are known
only after it sees the offered plan. The caller passes no timeout and cannot
cancel planning. The developer documentation describes a timeout the library
fixes for planning, but the library does not enforce one yet, so a catalog
query that stalls during planning blocks the engine's optimizer until the
source answers. See
[Optimizer-time Data Source I/O](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/query-engine-pushdown.md#optimizer-time-data-source-io).

**Planning and reading can run in different processes.** Engines such as
Spark and Trino plan on one node and read on others.

::: details Execution in another process
The planning process encodes the adopted remote execution as opaque bytes.
The adapter carries them in its split or partition, and the reading process
restores them on a session it opened itself. The bytes hold no credentials,
connections, or local plan, and are valid only for the same library version.
See
[Execution in another process](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md#execution-in-another-process).
:::

[^rules]: See [Rewrite rule selection](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/pushdown-planning.md#rewrite-rule-selection).

[^params]: See [Resolve pushdown parameters before the connector](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/design/resolve-pushdown-parameters-before-the-connector.md).

[^superset]: The contract also describes a best-effort remote filter, which returns a superset of the requested rows while the generated local plan removes the false positives ([Filters and types](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#filters-and-types)). Approximate filtering of this kind is deferred ([Substrait subset](https://github.com/scalar-labs/scalardb-analytics-connectors/blob/main/docs/connector-contract.md#substrait-subset)), and no connector implements it today.
