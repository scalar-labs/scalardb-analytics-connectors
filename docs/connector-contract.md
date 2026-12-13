# Connector contract

## Summary

The connector contract is what Query Engine adapters and the Physical Catalog
may rely on when they call a connector. It defines the two capabilities, the
calling conventions shared by every request, metadata retrieval, data read,
the representation of read requests, and how these map onto the connector API.
It does not define how a connector is built; implementations follow this
contract, and this contract depends on none of them.

This document is the semantic source of truth for the connector boundary.
Analytics types are defined by the [Analytics type model](analytics-types.md),
and per-source mappings by each connector's
[type mapping](#type-mappings-and-coverage). Runtime formats
and generated bindings must preserve the behavior defined here.

## Capabilities

There is one Connector per supported system. Only generic ODBC Connectors
handle several kinds of Data Source each ([Support tiers](#support-tiers)). A
connector has two capabilities.

**Metadata retrieval** reads namespaces, tables, columns, Data Source types, and
constraints from the source's catalog and decides an Analytics type for each
column ([Metadata retrieval](#metadata-retrieval)). It consists of three
requests:

| Request | Input | Output |
| --- | --- | --- |
| Namespace list | A namespace name filter | Namespace names, and ranges whose list could not be read |
| Table list | A namespace filter and a table name filter; no namespace filter means all namespaces | Each table's namespace, name, and kind, and ranges whose list could not be read |
| Table metadata | A set of tables | One table metadata record per requested table, including tables that do not exist, may not be read, or were not found ([Missing information](#missing-information)) |

**Data read** returns the rows of one table as Arrow typed by Analytics types
([Data read](#data-read)). It consists of one request:

| Request | Input | Output |
| --- | --- | --- |
| Planned read | The remote execution of an adopted `PlannedPushdown`: its Connector-generated query and remote output schema, possibly carried from another process ([Read request](#read-request)) | An Arrow stream with the remote output schema |

Both capabilities follow the [calling conventions](#calling-conventions).
How inputs and outputs cross the API is defined in
[Connector API](#connector-api).

## Connector API and Data Source access

Callers use a connector through the connector API: a typed C ABI exposed by the
connector API library, which contains the connector SDK and the connectors
built into it. Read results cross it through the Arrow C stream interface,
and metadata and comparisons as typed C structures. A caller
names a Connector when it opens a data source, and the connector for that
Connector handles all later requests on it. The reason the connector API is
not ADBC is recorded in
[Expose a typed C ABI instead of ADBC](design/expose-a-typed-c-abi-instead-of-adbc.md).

Data Source access is the part of a Connector that reads the Data Source's catalog,
sends queries to the Data Source, and receives the results as Arrow. It takes one
of two forms, and a Connector uses exactly one form per supported system, which
its [static information](#static-information) states:

- **ADBC access** goes through an ADBC (Arrow Database Connectivity) driver, an
  artifact separate from the library that the library loads from the location
  it receives at initialization.
- **Direct access** is performed by code built into the library.

~~~text
adapter / Physical Catalog
   | connector API (C ABI)
   v
connector SDK + Connectors (one library)
   |
   +- ADBC access ---> ADBC driver (separate artifact per source) ---> data source
   |
   +- direct access (built into the library) -----------------------> data source
~~~

The rules each form follows are in
[Data Source access rules](#data-source-access-rules).

In either form, the connector alone decides types: the ADBC driver or the code
that reads the source only carries the source's data, and the connector turns
it into Analytics values according to the
[type mapping](#type-mappings-and-coverage). The connector is the only
interpreter of the source, as recorded in
[Make one connector interpret each data source](design/make-one-connector-interpret-each-source.md).

## Calling conventions

This section defines the conventions shared by both capabilities. Rules
specific to each capability are in [Metadata retrieval](#metadata-retrieval)
and [Data read](#data-read), and the concrete API shape is in
[Connector API](#connector-api).

### Units and concurrency

Callers use the following units of the connector API. Functions that open a
data source, a session, or a read operation return a handle, and later
functions name their target by handle.

| Unit | Meaning |
| --- | --- |
| Library | Initialized once per process by the one component that owns it there, as described below. Receives the locations of ADBC drivers and ODBC drivers, and logging settings. |
| Data source | Holds one data source's connection settings and credentials. One is opened per registered data source and reopened when connection settings change. |
| Session | One connection to that data source. For a direct-access source without connections, the unit that runs one request at a time. Callers open as many as they want concurrent requests. |
| Operation | One read request. Owns cancellation and error retrieval. Source resources are created at the first pull. |
| Result stream | The result of a read operation, as an Arrow `ArrowArrayStream`. It owns no resources and only pulls results from the operation's resources. |
| Cancellation | A caller's means of cancelling metadata requests, passed to them and cancelled from any thread. |

A metadata request is one call that returns its whole result
([Requests and results](#requests-and-results)); it has no operation or stream.

If a stream is released without ever being pulled, nothing was sent to the
source. If an operation is cancelled before its first pull, the first pull
returns `cancellation`.

The library is initialized in the process that uses it, and exactly one
component in that process owns its initialization and shutdown:

- **Query Engine process.** The library normally runs inside a Query Engine's
  process, such as a Spark executor or a Trino worker, where the Query Engine
  loads the adapter and the adapter is the library's only caller. The adapter
  owns the library: it initializes it when the Query Engine loads the adapter,
  with settings taken from the Query Engine's configuration, and shuts it down
  only when the Query Engine unloads the adapter.
- **Embedded Query Engine.** An application can embed a Query Engine, such as
  DuckDB or DataFusion, in a process that also runs other callers, such as the
  Physical Catalog. The application owns the library: it initializes it before
  any caller uses it and shuts it down after every caller has closed its data
  sources. The adapter and the other callers receive the initialized library
  and share it; none of them initializes or shuts it down. A caller that can
  run in either case, such as an adapter the application loads as a plugin,
  asks the library whether it is initialized and initializes it only when it
  is not.

Every initialization setting has a single process-wide value, so per-caller
initialization would need a rule for conflicting settings. The library returns
`invalid state` when asked to initialize while already initialized; it does
not count references to accept a second initialization, because that would let
callers decide when shutdown happens and take shutdown ordering away from the
owner. A process loads the library as one shared library and callers do not
statically link private copies, because each copy would be initialized
separately and would create its own settings and ADBC driver manager.

Concurrency follows these rules:

- The library and data sources may be called from several threads at once. A
  caller may open sessions on one data source concurrently, one per thread.
- A caller does not call one session, operation, or result stream from several
  threads at once. The exception is cancellation, which any thread may call
  ([Cancellation and timeouts](#cancellation-and-timeouts)).
- A session runs at most one request at a time. Sending a request on a session
  whose read stream has not been fully pulled or released returns
  `invalid state` for the new request and leaves the stream running. Waiting
  instead would block a caller that reads the stream on the same thread.
- A connector holds at most one source connection per session and has no
  connection pool. A caller that needs concurrency opens that many sessions
  and decides whether to reuse them.
- A caller releases children (sessions of a data source, operations of a
  session, result streams of an operation) before their parent. If the order
  is wrong, the connector still never touches freed memory, and calls on a
  child after its parent was released return `invalid state`.

### Connection settings and credentials

The application passes a registered data source's connection settings as
options when it opens the data source. The connector owns their meaning. It
describes the options it accepts in the library's
[static information](#static-information), and the application builds its
registration settings from that description without interpreting their
content. The connector validates the settings when it opens the data source;
invalid settings produce an `invalid settings` error naming the offending
option.

Credentials are handled as follows:

- The connector marks in its static information which accepted options carry
  secret values. The application hides those values from display and logs.
- Each secret value is passed as its own option, never embedded in a connection
  string, because a caller cannot tell which part of a connection string to
  hide.
- The connector keeps secret values only while the data source and the
  sessions using it are alive and erases them once all of them are released.
- The connector passes secret values to its Data Source access: as options to the
  ADBC driver with ADBC access, which also keeps them for that period, or to
  the code that reads the source with direct access. In both forms that driver
  or code keeps secret values out of logs and errors
  ([Data Source access rules](#data-source-access-rules)).
- The connector API has no function that returns a received secret value.
- To rotate credentials, the caller opens a new data source and closes the old
  one after the operations on it finish.

### Requests and results

Reads and metadata requests return their results differently, because only a
read needs to be started before it is consumed:

- **A read** is started by a function that validates the request and
  immediately returns an operation handle and an Arrow result stream; the query
  is sent to the source when the first batch is pulled. An adapter starts a
  read while planning and pulls it later, and a read's rows are columnar data
  that can exceed memory.
- **A metadata request** is one call that sends the request, reads the catalog
  to the end, and returns the whole result as typed structures
  ([Functions](#functions)). Metadata is read to be held whole, and each
  target's own failure is already part of the result
  ([Missing information](#missing-information)), so streaming it would add
  release cases without letting a caller act on part of it.

`plan_pushdown` may call Data Source access while resolving a validated plan.

- Validation errors (`invalid request`, `invalid state`) are returned
  immediately by the function that starts a read, and by a metadata request
  before anything is sent.
- Errors at the source are returned as pull failures of a read, by the
  metadata request itself, or directly by `plan_pushdown` during resolution.
  The caller retrieves a read's structured error from its operation
  ([Errors in the API](#errors-in-the-api)).
- A read stream's schema is available before the source is queried; it follows
  from the request and the expected schema ([Read request](#read-request),
  [Schema check](#schema-check)).

For reads, creating and executing are not separate steps because a
created-but-not-run state would add another set of release cases.

A read stream is pulled in order. A caller may release it before receiving
every batch; release means the rest is not wanted, and the connector stops the
source query and returns its resources. A session whose stream was released
early accepts the next request.

A read is complete only when its stream has been pulled to the end without an
error. A caller never treats the result of a read that ended by cancellation,
timeout, or error as complete; how much of it is valid is defined in
[Incomplete reads](#incomplete-reads). A metadata request that fails returns
only its error, never part of its result.

### Cancellation and timeouts

A caller can cancel any running request from any thread: a read through its
operation, including while the first pull waits for the source, and a metadata
request through the cancellation it was given. On cancellation the connector
promptly stops the source query and its own reading. With ADBC access it uses
the driver's cancellation, and only drivers whose cancellation stops the query
at the source are used ([Data Source access rules](#data-source-access-rules)).
With direct access the connector itself stops reads and source calls in
progress. The next pull of a cancelled stream, or the cancelled metadata
request, returns `cancellation`.

A cancellation is not reset: once cancelled, it stops every metadata request
running with it, and every later request given it returns `cancellation`
before anything is sent to the source. A caller that cancels requests one at a
time creates one cancellation per request.

The caller specifies a timeout per request. For a read it counts from sending
the query to the source at the first pull until the stream has been pulled to
the end; it does not count from starting the operation, so that an adapter that
starts an operation while planning and reads it later does not time out before
reading. For a metadata request it counts from the call. A request that
exceeds its timeout is stopped the same way as a cancellation and returns
`timeout`.

A separate connection timeout is set by an option when opening a data source.
Opening a data source or a session connects before returning a handle (for
sources with connections) and cannot be cancelled, so that limit is what stops
it.

After a cancellation, timeout, or error, the connector decides whether the
session remains usable. A session whose source connection broke in the middle
is never usable again because the connection state is unknown. An unusable
session returns `invalid state` to the next request; the caller closes and
reopens it.

### Errors

Errors are returned with one of the following kinds. Each error says whether
it may be retried, meaning the same request sent again unchanged may succeed.
The retry flag in parentheses is the default; a connector may decide otherwise
for an individual error. For example, a connection failure caused by an
unresolvable host name is not retryable.

| Kind | Meaning |
| --- | --- |
| `invalid settings` | Connection or library settings are invalid (not retryable). |
| `connection` | The data source cannot be reached, or the connection broke (retryable). |
| `authentication` | Authentication failed (not retryable). |
| `permission denied` | The connector confirmed that the credential lacks the privilege to read a particular target (not retryable). |
| `invalid request` | The request's shape or range is invalid (not retryable). |
| `invalid state` | The call order or session state prevents accepting the request ([Units and concurrency](#units-and-concurrency), [Cancellation and timeouts](#cancellation-and-timeouts)). Finish the running stream or reopen an unusable session. |
| `does not exist` | A stale registration: the connector confirmed that a table or column the request references no longer exists at the source (not retryable). |
| `schema mismatch` | A stale registration: the schema check found that the current type or nullability of a column the request references no longer matches the table shape used for planning ([Schema check](#schema-check)) (not retryable). |
| `not found` | A table or column the request references is not found at the source, and the connector cannot tell whether it was removed or is hidden for lack of privilege, because the source silently omits what the credential may not read ([Missing information](#missing-information)). Read the table metadata again; while the target is still not found, check the privileges and whether it was removed at the source (not retryable). |
| `data` | A value that cannot be carried exactly was encountered ([Values](#values)) (not retryable). |
| `cancellation` | The caller cancelled (not retryable). The caller cancelled, so the caller decides whether to resend. |
| `timeout` | The specified time was exceeded (retryable). |
| `resource` | The source or the connector ran out of a resource such as connections or memory (retryable). |
| `data-source` | The Data Source could not run the request for a reason not covered above, such as a serialization failure. The Connector decides retryability from the Data Source error. |
| `internal` | A defect in the connector, including its ADBC driver or the code that reads the source (not retryable). |

A **stale registration** is the condition `does not exist` and `schema
mismatch` report: the table shape used for planning, registered in the
Physical Catalog or read earlier from the Connector, no longer matches the
source, and the table metadata must be read again, by re-registration or by
the caller's own reread. A caller that recovers by reading the table metadata
again treats both kinds alike. `not found` is not a stale registration: the
change is not confirmed, and rereading the table metadata reports the table as
"not found" again until its privileges or its existence change at the source.

Whether an error fails the whole operation or is recorded per target is
defined for
[metadata retrieval](#cancellation-and-errors-for-metadata) and
[data read](#incomplete-reads).

Error messages and diagnostics never contain credentials or the secret parts
of connection strings. They also never contain values derived from user data,
such as filter literals. Messages returned by the data source can contain user
data, so they are returned separately from the connector's own message
([Errors in the API](#errors-in-the-api)). The same rule governs what a
connector may emit in logs, metrics, and diagnostics: never credentials, secret
option values, whole connection strings, literal and parameter values, row
data, or messages returned by the data source.

### Compatibility and versions

The library and its callers (the application, the Physical Catalog, and
adapters) ship in the same application distribution and are updated together.
They are built from the same C header and the same set of Analytics types, so a
caller never receives an Analytics type, error kind, output column, or item it
was not built to handle. This contract therefore defines no rules for a caller
paired with an older or newer library. If adapters are distributed separately
or rolling upgrades become a requirement, the direction of allowed version skew
will be decided then and rules added for it.

The library has a version. It names the release and is returned in the
[static information](#static-information). Type mappings have no version of
their own; a change in how a source is mapped appears as a change in the
connector's version, apart from the choices a data source's mapping options
make ([Type mappings and coverage](#type-mappings-and-coverage)). A source
metadata schema has no version of its own either; it describes the documents
the connectors of the same library return.

Exchanging Analytics types between distributions, such as between nodes of a
data mesh, is outside this contract.

Adding a Connector is completed by adding a connector, the Connector's type
mapping, and, with ADBC access, its ADBC driver, without changing the C ABI or
its callers. Data Source-specific information therefore travels only as data in
the static information and connection options; no Data Source-specific function
or item is added to the connector API.

### Calling-convention conformance tests

These tests check the calling conventions and the ADBC driver version check
([Data Source access rules](#data-source-access-rules)), which hold for every
connector. Cancellation and timeout are tested with both metadata and read
requests; stream release applies to reads.

| Action | Expected result |
| --- | --- |
| Release a parent before its child, then call the child | `invalid state` |
| Send a request on a session before its read stream ends | The new request returns `invalid state` and the stream continues |
| Cancel a cancellation, then send a metadata request with it | The request returns `cancellation` and no query was sent to the source |
| Cancel from another thread while a metadata request waits for the source | The request returns `cancellation` and the source query has stopped |
| Fail a metadata request partway | The request returns only its error, and the session accepts the next request unless the connection broke |
| Cancel from another thread before the first pull | The first pull ends with `cancellation` and no query was sent to the source |
| Release a stream without pulling | Nothing was sent to the source |
| Cancel from another thread during a pull, including while the first pull waits for the source | The next pull ends with `cancellation` and the source query has stopped |
| Exceed the request timeout | Ends with `timeout` and the source query has stopped |
| Release a stream partway | The source query stops and the same session accepts the next request |
| Break the source connection during a pull | The session becomes unusable and the next request returns `invalid state` |
| With ADBC access, install an ADBC driver outside the supported version range and open a session | Opening the session returns `invalid settings` |
| Send a read request whose plan is not valid Substrait | Starting the operation returns `invalid request` |
| Fail during a pull | Retrieving the operation's error yields its kind and retry flag |
| All of the above | Secret values and filter literals never appear in error messages, diagnostics, or logs |

## Metadata retrieval

A connector reads namespaces, tables, columns, Data Source types, and constraints
from the source's catalog and decides an Analytics type for each column.

This section does not define:

- the stability of Physical Catalog resource identifiers, how receivers
  persist and version the table metadata they store, change notification, or
  delivery to the Semantic Catalog; these belong to the Physical Catalog's own
  input and reference contracts. How stored metadata is compared with a newer
  retrieval is defined here
  ([Comparing table metadata](#comparing-table-metadata)), and what a
  difference means to a receiver is the receiver's;
- reading rows, which is [Data read](#data-read) and
  [Read request representation](#read-request-representation);
- how connectors are built; or
- which data sources the product allows to be registered.

### Metadata requests

The name filters of the namespace list and the table list are sets of names. A
target is returned only if its name exactly equals one of them. Names are
compared as the source reports them, without case folding
([Table metadata](#table-metadata)). Patterns and wildcards are not accepted.
When a source cannot filter by name, the connector lists and then filters, so
every connector accepts filters.

Patterns are not accepted because escaping, case handling, and wildcard
semantics differ by source and cannot be given one meaning. The Physical
Catalog filters by names a user has chosen and needs no patterns; a caller that
needs patterns can list without a filter and filter itself.

The table list can span namespaces. When a source cannot list several
namespaces in one query, the connector queries each namespace internally and
returns one result, so callers never need to call per namespace.

Each request returns its whole result when it returns. There is no cursor to
continue across calls; a caller that wants a smaller result narrows the request.

A list is not a snapshot of the source at one point in time; the source may
change while it is being read. The point in time of table metadata is given
by each table's retrieval time
([Retrieval info and determinism](#retrieval-info-and-determinism)).

### Table metadata

The record a connector returns for one table is its table metadata. It holds
both what the source declares and the Analytics types the connector derived.
They are separate items in one record, and receivers treat them separately:
the source declaration is an observation of the source, while Analytics types
are a derived record of the connector's mapping.

Each table read is returned in two layers:

- **Source metadata** is what the connector read about the table, in a shape
  the connector defines, such as PostgreSQL `pg_catalog` facts. It is returned
  as a JSON document. The Semantic Catalog receives it as material for meaning,
  and an LLM interprets it, so it has no fixed schema across Connectors. Each
  connector instead publishes the JSON Schema of its own documents, with a
  description of each item, in the [static information](#static-information),
  so a reader can interpret a document without knowing the connector.
- **Table metadata** is the source-independent subset that this section
  defines. The connector derives it from the source metadata and the data
  source's mapping options, which choose how a Data Source type maps
  ([Type mappings and coverage](#type-mappings-and-coverage)), so it states
  nothing that the source metadata does not. Source metadata holds only what
  was read; mapping options are not part of it.
  The Physical Catalog registers it
  to plan and run queries. It also includes items the Physical Catalog itself
  does not use, such as unique indexes and CHECK constraints, because the
  Semantic Catalog relies on them too.

How each receives these layers and which items it uses is defined by their own
input and reference contracts.

Table metadata returns, per level:

| Level | Items |
| --- | --- |
| Data source | The retrieved range and the retrieval info |
| Catalog | Name; omitted for sources without catalogs |
| Namespace | Name; for files and table formats, the path hierarchy under the registered location or the table-format catalog's namespace |
| Table | Name, kind (table, view, external table, and other kinds the source distinguishes), source identifier ([Data Source identifiers](#data-source-identifiers)), columns, and constraints |
| Column | Name, ordinal, nullability, Data Source type, Analytics type or unsupported ([Unsupported columns](#unsupported-columns)), and Data Source identifier |

Names are returned as the source spells them, without case folding. Ordinals
are the source's column order and have no gaps.

Table metadata items are limited to those that receivers use with the same
meaning regardless of Connector. An item without a user has no basis for
deciding which meaning is correct and cannot be checked by conformance tests.
For the same reason, an attribute many sources have does not become a table
metadata item until a receiver needs it, and table metadata has no key-value
item for Data Source-specific attributes; those belong to the source metadata.
When a receiver needs a source attribute with one meaning across Connectors,
it is added to table metadata as an optional, typed, source-independent item.

Table metadata holds the facts about a table that callers rely on when they
analyze and optimize queries in their own engine. Information a Connector uses
only to decide how to execute, such as a column's collation when deciding
whether a comparison can be pushed down, is not table metadata; the Connector
reads it from the Data Source when it needs it. Which items fall on which side
is decided against this criterion as Connectors are implemented, not
enumerated in advance.

### Constraints

The returned constraints are primary keys, unique constraints and unique
indexes, foreign keys, and CHECK constraints. NOT NULL is returned as column
nullability.

| Constraint | Items |
| --- | --- |
| Primary key | Constraint name and its columns in order |
| Unique constraint or unique index | Name, columns in order, whether it is a constraint or an index, and, for a partial index such as PostgreSQL `UNIQUE (code) WHERE deleted_at IS NULL`, its condition in the source's notation |
| Foreign key | Constraint name, its columns, the referenced table, and the referenced columns; references stay within the same data source |
| CHECK constraint | Constraint name and expression in the source's notation, uninterpreted |

The connector does not interpret partial-index conditions or CHECK
expressions. Returning conditional uniqueness as unconditional uniqueness would
lead users to misidentify rows, so the condition always accompanies it. When a
source does not enforce a constraint, such as a declared-only constraint, the
connector returns that distinction. Non-unique indexes, defaults, and
generated-column expressions are not returned. For sources without constraints,
such as Parquet and CSV, the connector records constraints as "not offered"
([Missing information](#missing-information)), which does not mean the source
has none.

### Data Source identifiers

A source identifier is a value, separate from the name, that the source uses
to refer to the same object: a PostgreSQL table OID, a SQL Server `object_id`,
or an Iceberg table UUID and field ID.

A connector returns one only when the source provides it and it is readable
with the retrieval privileges. It is the source's own value, never a value
synthesized by the connector. Comparison uses it to match columns across two
observations of a table ([Comparing table metadata](#comparing-table-metadata));
what a match or its absence means is the receiver's. How it
determines Physical Catalog resource identifiers belongs to the Physical
Catalog's contracts.

### Retrieval info and determinism

Table metadata and source metadata are deterministic: when the source's state
and the data source's connection options are the same, a connector of the
same version returns the same content, in the same order. Columns are ordered
by ordinal, and constraints by kind, name, and columns. Values that change without a change at the source, such as the
retrieval time, are not part of the content and are carried separately as
retrieval info.

Determinism lets a receiver detect changes by comparing the metadata it stored
with newly retrieved metadata. The library performs that comparison
([Comparing table metadata](#comparing-table-metadata)).

The same table can receive different Analytics types from a different
connector, connector version, or ADBC driver or driver version, or from a
different value of a mapping option of its data source. A different type
mapping or a different fixed setting appears as a different connector
version ([Type mappings and coverage](#type-mappings-and-coverage),
[Data Source types](#data-source-types)). With direct access, the code that
reads the source is built into the connector and its versions are part of the
connector's version ([Data Source access rules](#data-source-access-rules)), so the
connector's name and version identify them. A mapping option is part of the
data source's connection options, which the receiver registered, not of the
retrieval info. To trace the cause of a difference, table metadata carries
retrieval info:

| Item | Content |
| --- | --- |
| Implementation | The producing connector's name and version, and the library version ([Compatibility and versions](#compatibility-and-versions)) |
| ADBC driver | The driver's name and version ([Data Source access rules](#data-source-access-rules)); present only with ADBC access |
| Retrieval time | Per table, the time the connector read the source's catalog |

How the Physical Catalog versions stored table metadata belongs to its own
contracts.

### Missing information

Metadata retrieval distinguishes information it could not obtain from
information that does not exist. If the Physical Catalog read "permission
denied" or "not found" as "does not exist", missing privileges would be
recorded as dropped columns or tables. A table that could not be read has one
of two states, by what the connector knows of the cause:

- **permission denied**: the table is known to exist, and the credential lacks
  the privilege to read its content.
- **not found**: the table is not found, and whether it exists is unknown,
  because the catalog silently omits tables without privilege.

A transient failure is not recorded per table; it fails the request
([Cancellation and errors for metadata](#cancellation-and-errors-for-metadata)).

| Situation | Result |
| --- | --- |
| The table is known to exist but its content cannot be read for lack of privilege | The table is returned as "permission denied", with its name and reason and no columns |
| A table named in a table metadata request does not exist | The table is returned as "does not exist", with its name and no columns, only when the connector can confirm it does not exist; otherwise as "not found", with its name and reason and no columns. For example, when a catalog omits tables without privilege (such as PostgreSQL `information_schema.tables`), absence cannot distinguish nonexistence from missing privilege. |
| Columns were read but constraints, source identifiers, or some Data Source types could not be | The table metadata is returned as incomplete, naming the missing items |
| The catalog silently omits columns without privilege (such as PostgreSQL `information_schema.columns`) and the connector read it in a way that cannot detect missing columns | The table metadata is returned as incomplete |
| A namespace or table list cannot be read | The unreadable range is returned and no targets in it |
| The request failed partway | The rules in [Cancellation and errors for metadata](#cancellation-and-errors-for-metadata) apply |

An item the connector never returns for its Connector, such as constraints for
Parquet, is not a missing item. Table metadata records it as "not offered",
distinct from incomplete. Incomplete
table metadata asserts nothing about its missing items, and a comparison never
reports a missing item as a difference
([Comparing table metadata](#comparing-table-metadata)). A comparison does
report a column absent from a read that may hide columns as removed: that is
an observation, not a drop, and the receiver decides what it means. A dropped
table is indicated only by "does not exist", never by "permission denied" or
"not found".

### Comparing table metadata

A receiver that needs to detect changes stores the metadata it based its
decisions on and later passes it, with a newly retrieved one, to the library's
comparison. Each receiver uses the part of a table's record it needs: the
Physical Catalog table metadata, and the Semantic Catalog source metadata. One set of
rules serves every receiver, so the same source change is reported as the same
difference whoever asks. If each receiver compared on its own, differences in
how it matched items and read incomplete metadata would turn one change into
different changes.

A comparison reports only facts: values observed on both sides that differ.
A connector cannot observe why it could not read something, such as missing
privileges, so the comparison infers nothing from what was not observed: not
a drop, a rename, or a change of privileges. What a difference means is for
the receiver to decide. Its first question is whether anything differs, so a
comparison with no difference returns no result, and the receiver needs to
inspect nothing else.

A comparison takes the table metadata or source metadata of a retrieved record
exactly as the [Connector API](#connector-api) returned it, so a freshly
retrieved value is passed without conversion. How a caller stores a value and
rebuilds it for a later comparison, including across processes or networks,
is the caller's; this contract defines no storage format, digest, or schema
version. Choosing which stored table pairs with which new one belongs to the
caller, who pairs them by table name. Only a table that was read has table
metadata and source metadata, so only tables read on both sides are compared;
that a table does not exist, may not be read, or was not found is already
known to the caller from its records.

The two comparisons differ in what they depend on:

- **Table metadata** has one shape for every Connector, so its comparison
  depends on no Connector. It reports item by item what differs, as below.
- **Source metadata** has the shape its connector defines, so its comparison
  depends on that connector. Source metadata names its connector, and that
  connector, which must be built into the library, restores both documents to
  its source metadata type; no data source is needed. The two are compared as
  JSON documents, which covers what table metadata does not hold. No table
  metadata is derived for this comparison: the table metadata of each
  observation is the one its retrieval returned, compared on its own.
  Documents of different connectors, or a document the connector cannot
  restore, for example one stored before an update that changed its shape,
  make the comparison an `invalid request`.

Retrieval info, such as the retrieval time and the producer, is never part of
either comparison: it changes without a change at the source. A caller that
needs to know whether the producer changed compares the retrieval info itself.

An item is compared only when both sides observed it. An item missing on
either side, "not offered" on either side, or a Data Source type that was not
read on either side is not compared and yields no difference. Whether columns
may be hidden describes how the connector read, not the table, and is not
compared either.

Within a table metadata pair, items are matched as follows:

- Columns are matched by source identifier when both tables have the same
  source identifier and both columns have one, and by name otherwise. A column
  identifier, such as a PostgreSQL `attnum`, identifies a column only within
  its table, so the columns of a table with a new source identifier are matched
  by name. A column matched by source identifier under a new name has its name
  changed. Under the same table source identifier, columns of one name with
  different source identifiers are a removed and an added column.
- A column on only one side is added or removed. It is the observation that
  differs, whatever the reason.
- Constraints are matched by kind and name.
- The table's kind and source identifier are compared as attributes. Its name
  is not: the caller pairs the two sides by name.

Table metadata comparison returns, per pair, either no result or:

| Part | Result |
| --- | --- |
| Table | The table attributes whose values differ: kind and source identifier |
| Columns | Each added, removed, or matched column with differing attributes. A matched column carries both versions and names each attribute that differs: name, ordinal, nullability, Data Source type, Analytics type or unsupported reason, and source identifier |
| Constraints | Each added, removed, or matched constraint with differing attributes, carrying both versions of a matched one and naming each attribute that differs: enforcement, columns, unique kind, condition, referenced table, referenced columns, and expression |

Unchanged items are not listed, and a part without differences is empty.
Source metadata comparison returns, per pair, either no result or the
differences of the documents. Each document difference names its location as
a JSON Pointer and carries the older value, the newer value, or both. Object
members are compared by name. Array elements are matched by equality along
their longest common subsequence, so an inserted or removed element does not
make the elements after it differ. Between two matched elements, unmatched
elements are paired in order as changed elements located in the older
document, and the remaining ones are removed elements located in the older
document or added elements located in the newer one.

Comparison accepts only table metadata that is valid in this library's
structures, and only source metadata documents the producing connector can
restore. Metadata stored before a library update that changed either cannot be
compared.
[Compatibility and versions](#compatibility-and-versions) defines no version
skew, and stored metadata is the one place where output outlives a library
update; rules for comparing across library versions will be added when a
caller must keep comparing across such an update.

### Data Source types

- The connector reads the source's own catalog, such as `information_schema`
  or `pg_catalog`, and returns as the Data Source type exactly the value the type
  mapping names as its origin
  ([Type mappings and coverage](#type-mappings-and-coverage)). It does not go
  through a JDBC driver's reinterpretation.
- Settings of JDBC drivers, the ADBC driver the connector uses, and client
  libraries do not change the retrieved schema. The connector fixes the
  settings that change how types and values are produced, and raises its
  version when it changes them. Only a mapping option, which the connector
  interprets itself, chooses between mapping rules
  ([Type mappings and coverage](#type-mappings-and-coverage)).
- Where the source spells a type name relative to a session setting, such as
  PostgreSQL `format_type`, which omits the schema of a type on the
  `search_path`, the connector may accept that setting as a connection option.
  Such an option changes only how Data Source types are spelled, never
  Analytics types or values. When the option is omitted, the source's own
  setting applies, so changing that setting at the source changes the
  spelling.
- Excluded namespaces, such as PostgreSQL `pg_toast` and `pg_temp_*`, are
  listed by the connector as its own rule.

### Type mappings and coverage

A type mapping is a table that defines, for one Connector, where Data Source types
are read from, in what form they are returned, and how they map to Analytics
types. Each row is a mapping rule. The origin and form are fixed because the
same type is spelled differently depending on how it is read (PostgreSQL
`information_schema` reports `character varying` while `pg_type` reports
`varchar`); without fixing them, rule matching and conformance comparisons
would vary by implementation. There is one type mapping per Connector, not
one per connector. Each connector's README holds its type mapping, including
the origin of its Data Source types.

A Data Source type the type mapping does not list is not mapped, and its
column is unsupported ([Unsupported columns](#unsupported-columns)). A rule
names a type as the origin reports it, matched case-insensitively; parameters
such as `(p, s)` follow the rule's conditions. A rule maps only to Analytics
types, and among extension-encoded types only to registered ones
([Registered extension-encoded types](analytics-types.md#registered-extension-encoded-types)).
Values that cannot be carried exactly, such as PostgreSQL `numeric` NaN, are a
`data` error in data read under any rule ([Values](#values)).

A Data Source type whose values no admitted Analytics type holds is not
mapped, such as decimals with precision above 76 or without a declared
precision. A rule maps to the Analytics type whose Arrow encoding the source's
values naturally have, such as an unsigned integer to the unsigned integer of
the same width, rather than to a wider type that also holds them.

Type mappings have no version. The mapping is built into the connector, so the
connector's name and version, together with the data source's mapping
options, determine which mapping produced given table metadata or values.
Conformance tests
([Metadata conformance tests](#metadata-conformance-tests)) check that a
connector maps as its type mapping says.

A mapping option is a connection option the connector interprets itself to
choose between mapping rules, such as MySQL `tinyint1_as_boolean`, which maps
`tinyint(1)` to `Boolean` instead of `Byte`. It is a setting of the data
source, not of a session or a table: every table of the data source is mapped
with it, and source metadata does not hold it. The connector's type mapping
lists each mapping option, the rules it selects, and its default. Changing a
mapping option changes the table metadata of the tables it affects, not their
source metadata, and a receiver that registered a table with one value finds
the other as a difference of Analytics types
([Comparing table metadata](#comparing-table-metadata)).

A connector's coverage is the set of mapping rules it can satisfy, and it is
part of the connector's version. A rule
is satisfied when the connector, in a data read, can produce values of the
rule's Analytics type without changing the source's values. A type conversion
during a read is allowed only when it provably does not change values, such as
widening an integer. Matching types through value-changing conversions would be
the "cast the difference away" alternative rejected in
[Make one connector interpret each data source](design/make-one-connector-interpret-each-source.md).
Covered rules are mapped as the type mapping says, and a column that hits an
uncovered rule is unsupported. For one Connector, a connector never returns
an Analytics type different from the type mapping.

### Unsupported columns

A column whose Data Source type cannot be mapped to an Analytics type under the type
mapping and the connector's coverage is returned as an unsupported column
([Unsupported columns](analytics-types.md#unsupported-columns)). It has a name,
ordinal, nullability, and Data Source type, and no Analytics type. The connector
returns one reason:

| Reason | Meaning |
| --- | --- |
| Not mapped | The type mapping states that the type is not mapped |
| Mapping not implemented | The type mapping defines a mapping, but this connector version does not implement it: its ADBC driver, the code that reads the source, or its own conversion cannot produce values of that Analytics type without changing them, so the rule is outside its coverage ([Type mappings and coverage](#type-mappings-and-coverage)). A later connector version may map it. |
| Parameter out of range | The type is in the type mapping, but a parameter such as precision or unit exceeds the mappable range |

A connector never implicitly converts an unsupported column to a nearby type.

A covered column can still hold values that cannot be carried exactly; those
are handled by [Values](#values).

### Cancellation and errors for metadata

Metadata requests follow the [cancellation and timeout](#cancellation-and-timeouts)
rules and the [error kinds](#errors). Errors reach as follows:

| Error kinds | Reach |
| --- | --- |
| `permission denied` | Recorded per target as "permission denied" ([Missing information](#missing-information)); the request does not fail |
| `authentication`, `invalid request`, `invalid state`, `connection`, `cancellation`, `timeout`, `resource`, `data-source`, `internal` | The whole request fails and returns only its error, never the targets read before it ([Requests and results](#requests-and-results)) |

A target the catalog may hide without privilege is recorded as "not found"
rather than failing the request. `does not exist`, `schema mismatch`, `not
found`, and `data` do not occur as errors of metadata retrieval.

### Metadata conformance tests

These tests check, with each connector's fixture, that the connector meets
this section:

- Each Connector has fixtures containing every mapping rule of its type
  mapping, unmapped types, constraints, targets without privilege, nonexistent
  tables, several namespaces, and names that differ only in case.
- For each fixture, the expected table metadata is defined except for
  retrieval info.
- For covered rules the connector returns the expected Analytics type, and for
  columns hitting uncovered rules it returns unsupported columns with the
  reason "mapping not implemented". Any other result fails.
- Names, ordinals, nullability, Data Source types, and the representation of
  missing information match the expectations.
- Retrieving the same fixture twice returns the same table metadata, apart from
  retrieval info, in the same order.
- A nonexistent table is returned as "does not exist" for sources where the
  connector can confirm nonexistence, and as "not found" otherwise. A table
  without privilege is returned as "permission denied" where the connector
  can confirm that it exists, and as "not found" otherwise.
- Name filters return only exact matches, without case folding.
- Every extension-encoded type the connector returns is registered in the
  [Analytics type model](analytics-types.md#registered-extension-encoded-types).
  Returning an unregistered one fails.
- Constraints and source identifiers match the expectations where the
  connector returns them, and are recorded as "not offered" where the
  expectations say the connector does not return them.

Whether the coverage in the expectations matches the types and values a read produces is
checked by the [data read conformance tests](#data-read-conformance-tests).
Cancellation and timeout are checked by the
[calling-convention conformance tests](#calling-convention-conformance-tests).

## Data read

A connector returns the rows of one table as an Arrow stream typed by
Analytics types. The read is performed by the same connector as metadata
retrieval, with the same type mapping and the same fixed settings.

### Callers of data read

Only Query Engine adapters send read requests. When another product component
needs to inspect data values, such as sample values or value distributions,
its query passes through a Query Engine and reaches the connector as per-table
read requests.

Limits on result rows, bytes, and time are imposed on the result side by the
product, not by the connector. Passing a result row limit to a connector as the
read request's limit would change results when the Query Engine aggregates, as
in `SELECT DISTINCT`. Connectors perform no per-user authorization; a connector
uses the single credential registered for the data source.

To support those limits, a connector:

- stops on timeout and cancellation ([Cancellation and timeouts](#cancellation-and-timeouts)); and
- stops when the stream is released ([Requests and results](#requests-and-results)).

### Read request

A Query Engine adapter first offers a complete planning region. The request contains:

| Input | Meaning |
| --- | --- |
| Offered plan | A decoded Substrait `Plan` for one complete native region alternative selected by the Adapter |

The offered plan is the complete semantic input to Connector planning. The
request has no separate Query Engine or session-semantics side channel. An
Adapter must express required semantics in the Substrait plan or a declared
extension; if it cannot, it must not offer that native region.

After validating the offered plan, the connector resolves its opaque
`NamedTable` bindings, obtains the Data Source facts required by that complete
region, and decomposes it. The facts it uses exist only during planning and do
not cross the connector API. The result is a remote Substrait plan, an
optional local Substrait plan, and a Connector-owned query for the remote plan.
A successful request becomes a `PlannedPushdown`. It contains the plans,
opaque bindings, and the remote execution: the query together with the remote
output schema. The local plan, when present, consumes that remote output
through the reserved `ExtensionLeafRel(RemoteResult)` and must not
independently read a named table.
Credentials, secret values, open connections, and process-local pointers are
not part of the result.

The remote execution can run in another process, as when a Query Engine plans
on one node and reads on another. The planning process encodes it as opaque
bytes; the reading process restores them and starts the read on a session it
opened itself from its own registration settings. The bytes are valid only for
the library version that produced them, which holds because the library and its
callers are updated together
([Compatibility and versions](#compatibility-and-versions)). They carry no
credentials and no local plan. The library version and the Data Source are not
checked on restore; bytes that cannot be restored are `invalid request`.

Resolution happens after common validation, because the complete validated plan
determines which catalog and source facts are needed. Resolution may perform
Data Source I/O during planning, bounded by the library's fixed planning
timeout. A session may
prefetch or cache facts, but that is an implementation strategy rather than a
required planning-snapshot protocol.

Source attributes that planning relied on, such as collations, character sets,
the Data Source version, and session settings, are treated as unchanged when
the planned query runs. If they change between planning and execution, the
result is not guaranteed. The only check at execution is the
[schema check](#schema-check).

Every `PlannedPushdown` has this structure:

- the remote plan terminates in one table read;
- a local plan, when present, terminates in one `RemoteResult` whose schema
  equals the remote output schema; and
- the local plan's output schema equals the offered plan's output schema, or,
  without a local plan, the remote output schema equals it.

The structure does not prove that the decomposition is semantically equivalent
to the offered plan; the connector guarantees that
([Planning and residual operators](#planning-and-residual-operators)). Stable
identity and persistence are not part of the shared contract until a concrete
consumer requires them; the only restore is a remote execution carried to
another process as described above.

Remote execution accepts the remote execution of the adopted `PlannedPushdown`. Its Arrow stream must have
exactly the remote plan's output column names, order, Analytics types, and
nullability. It executes the retained opaque query directly and does not
translate the remote plan again. Before adopting the result, the Adapter must be
able to map that output and lower the complete local plan when present. If it
cannot, it discards that proposal without changing native state. After adoption,
the Query Engine executes the local plan when present. Row order is unspecified
unless a future accepted rule explicitly guarantees ordering.

### Relation to table metadata and unsupported columns

Each column's Analytics type in the stream equals the Analytics type the same
connector would return in that table's metadata at that time. A type that
differs between metadata retrieval and data read would contradict the
single-interpreter principle and is not allowed.

Unsupported columns never appear in a read stream. The expected schema is built
from the Analytics types of the table metadata used for planning, through
either [catalog path](architecture.md#catalog-paths), and contains no
unsupported columns. A request that references an unsupported column in its projection or
filter fails during Query Engine planning
([Unsupported columns](analytics-types.md#unsupported-columns)) and never
reaches the connector. If one does reach it, the connector returns
`invalid request` for a reference outside the expected schema.

### Schema check

Before returning the first row, the connector compares, for the columns the
request references, the expected schema's Analytics types with the Analytics
types obtained by mapping the types the source reports now. Nullability is
compared too: a column that is NOT NULL in the expected schema but now nullable
at the source is a mismatch; a column that is nullable in the expected schema
but now NOT NULL at the source is not, and the output column stays nullable.
This is the schema check. On mismatch the connector returns
`schema mismatch` instead of casting. A table or column referenced by the
request that the connector confirms no longer exists at the source returns
`does not exist`; both are stale registrations ([Errors](#errors)). A
referenced table or column the source may hide for lack of privilege, and that
the connector does not find, returns `not found`, and a table that is known to
exist but may not be read returns `permission denied`. When the check finds
both a confirmed change and a target it cannot verify, it returns the
confirmed change. The error details list, per mismatched column, its name, the
expected Analytics type and nullability, and the current Data Source type and
nullability.

Output nullability follows the expected schema, and nullability is compared,
because adapters convert according to the planned types including nullability
([Execution](analytics-types.md#execution)). Otherwise an adapter could not
convert output the connector accepted.

The types the source reports may come from type information attached to query
results, such as a PostgreSQL row description or MySQL column definitions.
When that information alone cannot identify the mapping rule (PostgreSQL
domains and enums, MySQL `ENUM`), the connector reads the catalog to complete
it. The schema check runs in the connector, rather than as a cast elsewhere,
for the reasons in
[Make one connector interpret each data source](design/make-one-connector-interpret-each-source.md).
An adapter that later receives a type different from the planned Analytics
type fails the query as a conversion failure. That failure happens after the
connector's check passed, so it is treated as a connector defect, not as a
stale registration.

### Values

A connector produces values as the type mapping says. Values that cannot be
carried exactly, such as PostgreSQL `numeric` NaN, MySQL `0000-00-00`, or a
time outside the Analytics type's range, are a `data` error under any mapping
rule. They are never turned into NULL or a nearby value.

They are not turned into NULL because that would silently change the source's
value and could make a pushed predicate disagree with a native residual
operator. The error occurs only when the value reaches connector output; a
A user can still read a projection or filter whose remote plan does not return
that value.

Carrying such values as NULL may be considered as a contract change only when
the error is shown to obstruct use on real data, together with a way to make
condition results agree.

### Incomplete reads

When a read ends with an error or a cancellation partway through the stream,
each row returned so far has correct values. Those rows are only part of the
result, and the caller never treats them as complete. `authentication`,
`permission denied`, `invalid request`, `invalid state`, `does not exist`,
`schema mismatch`, and `not found` are returned before the first row. Other kinds can occur
before the first row or partway.

### Consistency

A read request reads one point-in-time state of the source when the source can
run it as one query. There is no consistency across read requests: two tables
read in one query may reflect different points in time.

### Data read conformance tests

These tests check, with each connector's fixture, that the connector meets
this section and produces the types and values it returns in metadata
retrieval:

- Each Connector has fixtures with boundary values for every mapping rule
  (minimum, maximum, precision limit, time zones, NULL) and values that cannot
  be carried exactly.
- For covered rules, the connector returns the expected Arrow types and values.
  This substantiates the coverage in the fixture expectations.
- Projecting a column with a value that cannot be carried exactly is a `data`
  error; not projecting it is not.
- A remote plan followed by its optional local plan returns the same rows and
  schema as the offered region. A local filter may allow the remote plan to
  reduce source work without changing results.
  Fixtures include non-normalized expression trees and values whose comparison
  meaning varies by column, such as trailing spaces, letter case, accents, and
  columns with different character sets.
- Reading after changing a source column to a type that differs from the
  expected schema is `schema mismatch`, and so is reading after making a column
  that is NOT NULL in the expected schema nullable at the source. Reading after
  dropping a referenced column or table is `does not exist` where the
  connector can confirm the drop, and `not found` where the source hides what
  the credential may not read. Making a column that is nullable in
  the expected schema NOT NULL at the source is not a mismatch, and the output
  column stays nullable.
- Each error returns with its defined kind and retry flag.

Cancellation, timeout, retrieving errors mid-stream, and the absence of secrets
and literals are checked by the
[calling-convention conformance tests](#calling-convention-conformance-tests).

## Read request representation

This section defines the plan shared by a Query Engine adapter and a connector
while they negotiate pushdown. Substrait is the language-neutral interchange
representation at that boundary. Connector planning uses a strictly typed
internal representation of the accepted Substrait semantic profile, then
converts its result back to Substrait. That internal representation is not part
of this contract. The rationale is in
[Separate interchange and planning representations](design/separate-interchange-and-planning-representations.md).

### Requirement

The representation has one requirement: the Query Engine does not know the
Connector's SQL dialect. A Query Engine that wrote SQL in the Connector's SQL dialect would
hold data source knowledge, which the
[component responsibilities](architecture.md#product-context) give to the
connector alone: adapters hold no data source knowledge, and Query Engines
never access a data source directly. Changing the Query Engine would also
change the queries sent to the source, breaking the guarantee that a column
has the same type and value under any Query Engine.

### Substrait subset

A requested plan is passed as a decoded Substrait `Plan`. Substrait is a published
specification for expressing relational plans independently of any Query
Engine. `PushdownRequest` carries the offered plan. `PlannedPushdown` carries
the resulting remote and optional local plans beside the Connector-owned
executable query.

The request is non-parameterized. The adapter resolves every native runtime
parameter to a Substrait literal before offering the plan. Dynamic-parameter
expressions and plan-level `parameter_bindings` are outside the accepted
profile. The rationale is in
[Resolve pushdown parameters before the connector](design/resolve-pushdown-parameters-before-the-connector.md).

Offered and remote plans use the same explicit logical-operator shape. Their
role differs by placement: the offered plan describes the requested region,
while the remote plan describes the operators selected for Data Source
execution.

A plan whose required shape or fields cannot be read is rejected as `invalid
request`. A plan outside the shared contract shape is also rejected as
`invalid request`. A requested plan inside the shared subset can still be
`Unsupported` by a connector for its current Data Source facts; that is a
normal planning outcome, not an invalid request.

The initial accepted offered shape is:

~~~text
Plan
 +- RelRoot (output column names)
     +- ProjectRel? (outermost when present)
         +- FetchRel?
             +- FilterRel?
                 +- ReadRel
                     +- namedTable: the opaque table binding
                     +- baseSchema: the expected Analytics schema encoded as Substrait types
~~~

This is a logical, pre-pushdown plan. The operator order is fixed: filtering is
evaluated over the read schema, then the fetch keeps some of the filtered rows,
then projection is evaluated over the fetch output. A projection keeps each
row, so a query's LIMIT above its projection is offered as this fetch below
it. The offered `ReadRel` is a bare scan and does not contain `filter`,
`best_effort_filter`, or `projection` fields.

The initial accepted remote shape is:

~~~text
Plan
 +- RelRoot (remote output column names)
     +- ProjectRel? (outermost when present)
         +- FetchRel?
             +- FilterRel?
                 +- ReadRel
                     +- namedTable: the opaque table binding
                     +- baseSchema: the expected Analytics schema encoded as Substrait types
~~~

Shipped filtering, fetching, and projection remain explicit `FilterRel`,
`FetchRel`, and `ProjectRel` nodes. Substrait's `ReadRel.filter` and
`ReadRel.projection` instead describe operations already embedded inside a
scan. The common profile intentionally does not use those fields, because
pushdown planning here means deciding whether a logical operator belongs to the
remote or local plan. Mixing the two kinds of pushdown would obscure that
placement and create two representations of the same operation. The Connector's
remote query generator translates the complete remote tree into the Data
Source-specific query.

The optional local plan of a planned result has the same operators over the
remote output in place of the table read:

~~~text
Plan
 +- expected_type_urls: urn:scalardb:analytics:substrait:remote-result-schema:v1
 +- RelRoot (offered output column names)
     +- ProjectRel? (outermost when present)
         +- FetchRel?
             +- FilterRel?
                 +- ExtensionLeafRel (RemoteResult)
                     +- detail: Any
                         +- type_url: urn:scalardb:analytics:substrait:remote-result-schema:v1
                         +- value: the remote output schema as a serialized NamedStruct
~~~

The `RemoteResult` schema equals the remote plan's output schema, and column
references in the local `FilterRel` and `ProjectRel` are positions in it. A
local `FetchRel` counts the rows of `RemoteResult` that the local `FilterRel`
passes, in the order the remote output returns them. The
Adapter replaces the leaf with the remote Arrow stream.

A table's binding is the name path its
[table metadata](#table-metadata) returns, the names of its catalog, if any,
namespace, and table. A caller copies it from the table metadata, whether it
read the metadata from the Connector or from a store of registered metadata
such as the Physical Catalog
([Catalog paths](architecture.md#catalog-paths)), and never builds it from
other spellings of the names. Validation requires `namedTable` to be a
non-empty opaque table binding. Only the Connector interprets it. During Connector planning, the Connector must ensure
that the binding belongs to the current Data Source Session and resolve the
physical relation, columns, and source facts required by its rules and query
generator. Their representation and validation are Connector-private; failures
stop planning before a `PlannedPushdown` is constructed.

Details of the shape:

- Offered `FilterRel`, `FetchRel`, and `ProjectRel` represent the logical work
  to preserve across the remote and local plans. The initial `ProjectRel` subset uses direct
  field selections and an emit mapping. Project hints and common advanced
  fields are outside the initial profile.
- Offered `ReadRel.filter`, `ReadRel.best_effort_filter`, and
  `ReadRel.projection` are outside the initial contract. Approximate filtering
  with an exact local filter is deferred.
- `FetchRel` is a LIMIT and OFFSET without an ordering: it skips `offset_expr`
  rows and returns at most `count_expr` of the rest, and any such rows satisfy
  it. Each is a non-null `i64` literal; an unset `offset_expr` is zero and an
  unset `count_expr` returns every row. A negative value is `invalid request`,
  and an expression other than a literal, the deprecated `offset` and `count`
  fields, and common and advanced fields are outside the contract. A fetch
  runs remotely only when every operator below it does, because a fetch above
  a local filter counts rows the filter later removes. A fetch with an
  ordering (TopN) is outside the initial subset.
- Column references in offered `FilterRel` and `ProjectRel` nodes are positions
  in the expected read schema (`base_schema`) for this fixed initial shape.
- Column names in `root` and `base_schema` follow Substrait's depth-first order
  through `Struct` fields.
- Functions and the `logical` type are referenced through the plan's
  [extension declarations](#extension-declarations).

A plan in the current common validation subset reads exactly one named table.
The offered plan expresses logical operators as `FilterRel`, `FetchRel`, and
`ProjectRel`. The remote and local plans a connector returns have the structure
in [Read request](#read-request) and keep explicit `FilterRel`, `FetchRel`, and
`ProjectRel` nodes, with the local operators above `RemoteResult`. Aggregation,
sort, TopN, and join remain outside the common validation subset until their end-to-end
validation, execution, and adapter rewrite paths exist. Adding them does not
add operator-specific planner methods: they become additional shapes inside a
complete request.

Request-shape validation does not impose a runtime policy on the plan's
Substrait version metadata; the library accepts the Substrait version it was
built with. Adapters build only a complete region their native
planner can rewrite around safely; they do not need to convert a whole SQL
statement or native plan.

### Filters and types

The shared contract does not define a second filter language or require AND,
CNF, DNF, or another normal form. A filter remains a Substrait expression tree,
including nested expressions and disjunctions. The initial shared validation
profile resolves declared function anchors through the pinned comparison and
Boolean extension URIs, resolves direct base-schema field positions, typed
scalar literals, function result types, and arity, and checks that a filter
condition has a Boolean result. It does not independently type-check a Query
Engine-produced expression tree. The Substrait expressions in returned plans
are regenerated by the connector rather than copied from the offered plan.
A declared function outside the initial mapping remains structurally valid but
is marked as preventing pushdown, so the containing operator remains in the
local plan; a connector never places such an expression in a remote plan and
reports `Unsupported` rather than generate one. Before an expression remains in
the remote plan, the connector decides from the Data Source and session facts
it obtained for the planning call whether that expression has the required
meaning there.
The offered semantics of a comparison are the comparison its Analytics type
defines ([Comparison](analytics-types.md#comparison)); a Data Source's own
comparison does not change them.

For example, `Text` comparisons can depend on Data Source type, collation, character
set, and trailing-space behavior, while floating-point comparisons can depend
on NaN and signed-zero semantics. Those facts cannot be decided from the
operator and Analytics type alone. A Connector rewrite rule changes the plan
only when the composition of its remote and optional local plans preserves the
offered semantics. A best-effort remote filter must return a superset of the requested
rows, and the generated local plan removes false positives. Each rewrite rule
defines and tests its own semantic conditions.

The expected schema and literals map Analytics types to Substrait types as
follows:

| Analytics type | Substrait type |
| --- | --- |
| `Boolean` | `boolean` |
| `Byte`, `SmallInt`, `Int`, `BigInt` | `i8`, `i16`, `i32`, `i64` |
| `UnsignedByte`, `UnsignedSmallInt`, `UnsignedInt`, `UnsignedBigInt` | `logical` named `unsigned_byte`, `unsigned_smallint`, `unsigned_int`, and `unsigned_bigint`, over `i16`, `i32`, `i64`, and `decimal<20, 0>` |
| `Float`, `Double` | `fp32`, `fp64` |
| `Decimal(p, s)`, p up to 38 | `decimal<p, s>` |
| `Decimal(p, s)`, p above 38 | `logical` named `decimal` with `{"precision":p,"scale":s}`, over `string` holding the canonical decimal text |
| `Text` | `string` |
| `Blob` | `binary` |
| `Date` | `date` |
| `Time` | `precision_time<6>` |
| `Timestamp` | `precision_timestamp<6>` |
| `TimestampTz` | `precision_timestamp_tz<6>` |
| `Duration` | `interval_day<6>` |
| `Interval` | `interval_compound<9>` |
| `Array(T)`, `Map(K, V)`, `Struct(...)` | `list<T>`, `map<K, V>`, `struct<...>` |
| Extension-encoded types | The user-defined type `logical`, defined once in the ScalarDB Analytics Substrait extension |

`logical` takes three type parameters, in this order:

1. the type name: the extension name without its `scalardb.analytics.`
   prefix, such as `uuid` or `enum`
   ([Extension metadata](analytics-types.md#extension-metadata));
2. its parameters as a JSON string: `{}` for a type without parameters, and
   `{"members":[...]}` for `Enum`; and
3. the Substrait type that carries the value (the type corresponding to the
   storage type, called the carrier type here), which is always required.

The nullability of the `logical` type itself is the nullability of the field
or literal. The extension
declares `logical` as a structure with exactly one field of the carrier type. A
literal is a `Literal.UserDefined` in its `struct` form with the value in that
field. Adding an extension-encoded type does not change the extension.

Extension-encoded types travel as a Substrait user-defined type because
lowering them to their carrier type would make `Uuid` and `Text`
indistinguishable in the plan, so the connector could not validate the schema
or the concrete expression semantics.

Substrait has no unsigned integers and no decimal above 38 digits, so those
Analytics types also travel as `logical`, although their Arrow encodings are
Arrow's own types. Each carrier holds every value of its type: an unsigned
integer in the next wider signed integer, or `decimal<20, 0>` for 64 bits, and
a wide decimal as its canonical text, an optional `-`, integer digits without
leading zeros, and for a positive scale a point followed by exactly the
scale's digits. A literal whose carrier holds no value of the type, such as
`unsigned_byte` over 256, is an invalid request.

Conditions with literals that Substrait types cannot express, such as dates
outside `date`'s range, are not put in the plan by the adapter and stay in the
Query Engine.

### Extension declarations

A plan declares every extension it references in `extension_uris` and
`extensions`; URI, function, and type anchors are each unique within the plan.
The profile recognizes these declarations:

| Extension URI | Declarations |
| --- | --- |
| `https://github.com/substrait-io/substrait/blob/v0.69.0/extensions/functions_comparison.yaml` | Functions `equal:any1_any1`, `not_equal:any1_any1`, `lt:any1_any1`, `lte:any1_any1`, `gt:any1_any1`, `gte:any1_any1`, `is_null:any`, and `is_not_null:any` |
| `https://github.com/substrait-io/substrait/blob/v0.69.0/extensions/functions_boolean.yaml` | Functions `and:bool_bool`, `or:bool_bool`, and `not:bool` |
| `urn:scalardb:analytics:substrait:logical` | Type `logical` |

A function declared under any other URI or name is accepted and keeps the
operator that contains it out of the remote plan
([Filters and types](#filters-and-types)). A `logical` type declared under
another URI, a user-defined type that does not reference the declared
`logical`, and extension type variations are `invalid request`.

### Planning and residual operators

The Adapter offers a complete native region it can safely rewrite around. It
may issue other complete requests for alternative regions or topologies.
Pushdown planning evaluates that whole offered plan. The Connector resolves
the required source facts and decides, with its finite, tested rewrite rules,
which work runs remotely. Planning returns a remote plan, an optional local
plan, and the directly executable remote query. Data Source attributes used in
that decision come from the Data Source Session and must be valid for planned
execution rather than copied from an older Physical Catalog registration.

The Connector result is one of:

- `Planned` without a local plan: all work executes remotely;
- `Planned` with a local plan: the Query Engine executes that generated plan
  over the remote plan's output; or
- `Unsupported`: neither native nor remote planning state changes.

A `Planned` result remains a proposal until the Adapter verifies that it can
install the remote output and complete local plan. A failure to lower rejects
only that proposal. The Adapter may retain the original native plan or adopt a
result from another complete request; it never reports Query Engine lowering
limits to the Connector.

The remote plan need not be a structural subset of the offered plan. A rewrite
may introduce intermediate aggregates, such as remote `SUM` and `COUNT` with a
local division for partial `AVG` pushdown. The Connector guarantees that the
remote plan followed by the local plan is semantically equivalent to the
offered plan.

The Adapter owns native scan state, join shape, and local-plan conversion. If it wants
the optimizer to compare materially different regions or join topologies, it
issues multiple complete requests. The Connector does not combine those
requests. The connector does not evaluate residual predicates over the Arrow
batches it returns; remaining work is in the local plan.

Only the connector's plan-aware result authorizes a rewrite.

## Connector API

This section maps the requests and errors above onto connector API functions and the shape of exchanged data.
The exact C function names and structures are published in the C header
`crates/connector-api/include/scalardb_analytics_connector.h`, which is
generated from the library's declarations and versioned with the library.

### Format

- The connector API is a C ABI. Callers in other languages, such as the C++
  DuckDB adapter and the Java Physical Catalog, use it directly or through a
  per-language binding that wraps it.
- The library exports one C function, which returns a table of the functions
  below. A caller uses the header of the library version it loads, so the
  table carries no version of its own.
- Read results use the Arrow C stream interface (`ArrowArrayStream`); Arrow
  is used for read results only.
- Metadata requests, their inputs, and comparisons exchange typed C
  structures ([Metadata structures](#metadata-structures)), including
  Analytics types. The connector API defines no serialization of them; a
  caller that stores or sends metadata chooses its own form.
- Read requests are serialized Substrait plans (protobuf bytes).
- Static information is a versioned JSON document whose required content is
  defined in its section below.
- Errors use the structure in [Errors in the API](#errors-in-the-api).

### Functions

The connector API has these functions:

- **Library initialization and shutdown.** Initialization takes the ADBC
  driver location
  ([Data Source access rules](#data-source-access-rules)), and log level and destination.
  Static information ([Static information](#static-information)) can be read
  even before initialization, and so can whether the library is initialized.
- **Open and close a data source.** Input: Connector, connection setting and
  credential options, and connection timeout.
- **Open and close a session.**
- **Plan pushdown.** Input: a session and one complete offered Substrait region
  as a serialized `Plan`, with no envelope or version field of its own: the
  library and its adapters are built together
  ([Compatibility and versions](#compatibility-and-versions)). The Adapter constructs that
  region from a maximal native pattern it can rewrite around. After
  validation, the Connector resolves the opaque table bindings and any Data
  Source facts required by the region, decomposes it, and constructs the
  remote executable query ([Planning and residual operators](#planning-and-residual-operators)).
  The result is `Planned` or
  `Unsupported`; a planned result carries remote and optional local Substrait
  plans plus the executable query. Planning, including its metadata loading,
  is bounded by a timeout the library fixes; the caller passes none and cannot
  cancel it ([Optimizer-time Data Source I/O](query-engine-pushdown.md#optimizer-time-data-source-io)). A Connector may use a
  session-local cache, but no cache identity crosses the API boundary.
- **Create, cancel, and free a cancellation** for metadata requests
  ([Cancellation and timeouts](#cancellation-and-timeouts)).
- **Metadata requests.** Each takes a session, a timeout, and an optional
  cancellation, and returns its whole result, which the caller frees
  ([Requests and results](#requests-and-results),
  [Metadata requests](#metadata-requests)):
  - Namespace list: a name filter.
  - Table list: a namespace name filter and a table name filter.
  - Table metadata: the names of the requested tables.
- **Start a read.** It takes a request timeout and the remote execution of an
  adopted `PlannedPushdown`, or one restored from bytes, validates the
  request, and immediately returns the operation handle and its result
  stream; the query is sent at the first pull.
- **Encode and restore a remote execution** as opaque bytes for another process
  ([Read request](#read-request)).
- **Compare table metadata.** Input: two table metadata of one table, such as
  the table metadata of two retrieved records, or one built from the caller's
  stored form. Output: the differences, or none
  ([Comparing table metadata](#comparing-table-metadata)). It needs no handle.
  Table metadata that is not valid is an `invalid request`.
- **Compare source metadata.** Input: two source metadata of one table, each
  its connector's name and document. The library's connector of that name
  restores both. Output: the differences, or none. It needs no handle, but
  the library must be initialized.
- **Cancel a read operation**, from any thread.
- **Retrieve a read operation's error**, in the structure of
  [Errors in the API](#errors-in-the-api), after a pull ends with an error.
- **Close a read operation.**

At the language-neutral level, planning and read execution form this boundary:

~~~text
plan_pushdown(session, pushdown_request)
    -> Planned(planned_pushdown)
     | Unsupported(reason)
     | error

encode_remote_execution(planned_pushdown) -> bytes
restore_remote_execution(session, bytes) -> remote_execution | error

start_read(session, remote_execution, timeout)
    -> operation + ArrowArrayStream
     | error
~~~

`plan_pushdown` changes no native Query Engine state; the adapter interprets
the outcome and performs that rewrite. `start_read` accepts only an adopted
planning result. Source attributes used in planning are treated as unchanged
([Read request](#read-request)), and a schema or object mismatch found by the
[schema check](#schema-check) is a stale registration. The current execution does not invoke
the optimizer again, but its caller may retry the query and cause replanning.

A metadata request returns its whole result, and both comparisons return
their differences, as trees of C structures that pass to the caller, which
frees each tree through its root ([Metadata structures](#metadata-structures)). A table metadata
result has one record per requested table, in request order, and the
retrieval info of the request. A record holds the table's state and name and,
when the table was read, its table metadata, its source metadata, and the time
it was read. A record's table metadata and source metadata are the
comparisons' inputs as they are, so a caller compares what it retrieved without
converting it.

Namespaces are returned as sequences of names with no fixed depth. For sources
with catalogs, the first element is the catalog.

Each table metadata record states whether its table is complete, incomplete,
"does not exist", "permission denied", or "not found" ([Missing information](#missing-information)).

Table metadata is one record per table. Fetching names, columns, types, and
constraints through separate functions would let names and types of one table
disagree if the source changed between the calls.

For sources without namespace and table hierarchies, such as files and object
storage, the path hierarchy under the registered location maps to namespaces
and files or table-format tables map to tables.

### Metadata structures

Metadata requests and comparisons exchange the C structures published in the
header. Each mirrors one item of [Metadata retrieval](#metadata-retrieval) or
[Comparing table metadata](#comparing-table-metadata):

| Structure | Content |
| --- | --- |
| Names | A sequence of names: a namespace, a table, or column names. For sources with catalogs, the first name of a namespace or table is the catalog. |
| Namespace list, table list | Their entries, each an item or a range that could not be read, with its reason |
| Table metadata result | The records, and the retrieval info: the connector's name and version, the ADBC driver's name and version with ADBC access, and the library version |
| Table record | The state (complete, incomplete, "does not exist", "permission denied", or "not found"), the table, and, when read, the table metadata, the source metadata, and the read time in microseconds since the Unix epoch, UTC; the reason when "permission denied" or "not found" |
| Table metadata | The items of [Table metadata](#table-metadata): kind, source identifier, columns in ordinal order, whether columns may be hidden, and constraints in kind, name, and columns order. Reported items carry a value, missing with a reason, or not offered. |
| Column | Name, ordinal, nullability, source identifier, and type: mapped with its Data Source type and Analytics type, unsupported with its Data Source type and reason, or unread with a reason |
| Analytics type | Its kind and the parameters of that kind: precision and scale, an element type and its nullability, a key and value type, fields, or enum members. Nested types are structures of the same kind, so no second type notation is needed at the boundary. |
| Source metadata | The name of the connector that produced it and its JSON document |
| Differences | The parts of the comparison result, as listed in [Comparing table metadata](#comparing-table-metadata) |

The structures follow these rules:

- Every enumerated field and truth value is an unsigned integer with named
  constants; a truth value is 0 or 1. On input, a value outside them is an
  `invalid request`; on output, it is a newer contract.
- A field that its structure's state does not use is ignored on input and
  zero or absent on output.
- Text inside a structure is UTF-8 with a length in both directions, so an
  output structure can be passed back unchanged as an input.
- An input structure is the caller's memory. The library reads and validates
  it during the call and keeps no reference to it. Input that is not valid,
  such as a null name, an empty table name, or a column type without the
  fields its state requires, is an `invalid request`.
- An output tree passes to the caller and stays valid until the caller
  frees its root with the matching free function. A comparison with no
  difference returns no tree.

### Errors in the API

Errors are returned as a structure with these items:

| Item | Content |
| --- | --- |
| Kind | One of the [error kinds](#errors) |
| Retryable | Whether the request may be retried |
| Message | Composed by the connector; contains no credentials, literals, or messages returned by the data source |
| Data Source error code and message | As returned by the data source. The message may contain user data, so callers keep it out of ordinary logs. |
| Diagnostics | Ordered entries of a key and a typed value (Boolean, integer, floating-point, UTF-8, or bytes) attached by the connector, such as a vendor code. Keys may repeat. They are details for people and restricted logs, kept out of ordinary logs like the Data Source message, and callers do not branch on them. |
| Stale registration details | Per mismatched column, its name, the expected Analytics type and nullability, and the current Data Source type and nullability ([Schema check](#schema-check)); for missing tables or columns, their names |

A failing function returns this structure. When a pull of a read's result
stream fails, including when the first pull fails because of a source error,
the Arrow stream can return only an error number and string, so the caller
retrieves this structure through the read operation's error retrieval function.
An operation's error remains retrievable until the operation is closed.

### Static information

The library returns static information as a versioned JSON document, available
even before initialization:

- the library version ([Compatibility and versions](#compatibility-and-versions));
- for each built-in connector:
  - its name, version, and the Connectors it handles;
  - for each accepted connection option: its key, whether it holds a secret
    ([Connection settings and credentials](#connection-settings-and-credentials)),
    whether it is required, its value type, its default, and its description;
  - its form of Data Source access ([Connector API and Data Source access](#connector-api-and-data-source-access));
    and
  - with ADBC access, the ADBC driver name and the supported driver version
    range ([Data Source access rules](#data-source-access-rules)); and
  - the JSON Schema (draft 2020-12) of its source metadata documents
    ([Table metadata](#table-metadata)), whose descriptions state what each
    item means. Every source metadata document the connector returns conforms
    to it.

The application uses this information to build registration settings and to
decide which values to hide from display and logs. The Semantic Catalog uses a
connector's source metadata schema to interpret its documents. It holds no per-source
settings of its own, so adding a Connector does not change the application
([Compatibility and versions](#compatibility-and-versions)).

### Data Source access rules

Each connector uses one form of Data Source access
([Connector API and Data Source access](#connector-api-and-data-source-access)) and states
it in its static information.

With ADBC access:

- Each connector selects one ADBC driver and states the driver versions it
  supports.
- When it opens its first session, the connector checks that the version the
  driver reports is within that range and otherwise returns
  `invalid settings`.
- ADBC drivers are artifacts separate from the library. The library loads them
  through the ADBC driver manager from the location received at
  initialization. Where drivers are placed and how they are distributed belongs
  to the product's distribution, not to this contract.
- The connector fixes the driver options that change how types and values are
  produced, and raises its version when it changes them.
- The connector uses only drivers that keep secret values out of logs and
  errors and whose cancellation stops the query at the source.
- The name and version of the driver used are recorded in retrieval info,
  because a different driver version can return different types or values.

With direct access:

- The code that reads the source is built into the library.
- The connector fixes the settings of that code that change how types and
  values are produced, and raises its version when it changes them.
- That code keeps secret values out of logs and errors.
- The connector can stop reads and source calls in progress on cancellation
  and timeout ([Cancellation and timeouts](#cancellation-and-timeouts)).
- The versions of the libraries that code uses are fixed for each connector
  version. Changing one raises the connector version, and retrieval info
  identifies it through the connector's name and version.

## Support tiers

Two tiers of connector support are recognized. In every tier one connector
handles all access to a data source, and results do not change with the Query
Engine. The tiers differ in how much of the type rules in
[Data Source types](#data-source-types), [Type mappings and coverage](#type-mappings-and-coverage),
and [Unsupported columns](#unsupported-columns) they satisfy.

| Tier | What it is | Rules not met | Recurring problem |
| --- | --- | --- | --- |
| Data Source-specific | Reads the source's own catalog (for table formats and files, their own metadata) through an ADBC driver dedicated to the source or through direct access | None | None |
| Generic ODBC | Reaches the source through ODBC, with a dialect and type mapping per source | For sources whose own catalog cannot be read through ODBC, Data Source types and metadata follow the ODBC driver's report | Dependence on a driver's report, confined to one connector rather than varying by Query Engine |

When Data Source types come from an ODBC driver's report, their origin differs
from the origin in the existing source kind's type mapping. Because there is
one type mapping per Connector, such a case defines a type mapping as a
separate Connector that includes the path, such as SQL Server through ODBC.

An external Query Engine reached as a source, such as Trino, Spark, or
Databricks, is itself the Data Source and its connector is Data
Source-specific. The connector reads the engine's catalog and maps the engine's
types; how the engine maps the sources behind it is the engine's
responsibility, not the connector's.

## Implementability

The contract must be implementable by connectors other than PostgreSQL and
MySQL, such as connectors for Oracle, ScalarDB, generic ODBC, Trino, and
Iceberg, each meeting every item or staying within the contract by recording
what it does not offer. The contract therefore does not presuppose that:

- requests run at the source as SQL; planning requests arrive as Substrait,
  and the connector decides support and translation from the plan and current
  Data Source facts;
- a source has constraints or source identifiers; each can be recorded as not
  offered;
- namespaces have a particular depth; they are returned as name sequences;
- a source has PostgreSQL or MySQL type or comparison semantics; type mappings
  are per Connector, and comparison differences are absorbed inside the
  connector; or
- an ADBC driver exists for the source, or the source fits ADBC; a missing
  driver can be written, and sources that do not fit use direct access.
