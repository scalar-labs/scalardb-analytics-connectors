# Layer the caller APIs over one library

## Design question

Which layer defines what callers in different languages may rely on, and how
does each language's API reach the connectors?

## Decision

The [connector contract](../connector-contract.md), with the
[Analytics type model](../analytics-types.md), is the source of truth. The C
ABI of the connector API library is its one native representation, and every
language binding is a caller of that C ABI:

~~~text
connector contract (semantics)
  ^ represented by
  |
C ABI of libconnector_api  <-- DuckDB adapter
  ^                        <-- Java binding's JNI library <-- Spark adapter, other JVM callers
  |                        <-- Python binding
connector-sdk runtime and the Connectors, inside libconnector_api
~~~

- **A binding is a thin layer over the C ABI.** Its native part, such as the
  Java binding's JNI library, is a separate library that contains no Connectors
  and no runtime. It loads `libconnector_api` at run time and calls only the
  function table that `scalardb_analytics_connector_api` returns, as the DuckDB
  adapter does. `libconnector_api` contains no language-specific code.
- **One `libconnector_api` per process.** A binding can carry the library, and
  also loads a file the caller names, such as the distribution package's, so
  that a process that also loads the DuckDB extension holds one library
  ([Units and concurrency](../connector-contract.md#units-and-concurrency)).
- **The C ABI's types are shared, not copied.** Its `#[repr(C)]` types and
  function table belong to a crate with no runtime, which `connector-api` and
  each binding's native layer depend on.
- **The C ABI carries the whole contract.** Its functions state what a binding
  may rely on, including lifetimes, threads, and outputs on failure, so that a
  binding never depends on how the library is implemented.
- **The Rust API offers every operation a binding needs**, as the C ABI does,
  so that a binding can later call it instead of the C ABI.
- **A binding has the repository's one version** and is used with the library
  of the same version, because the library and its callers are updated
  together
  ([Compatibility and versions](../connector-contract.md#compatibility-and-versions)).
- **The conformance suite runs on the runtime**, below every representation. A
  binding's tests cover what the binding adds: conversion, errors,
  cancellation, and the lifetimes of its objects.
- **`connector-sdk` is not a caller API.** It serves Connector
  implementations, and its compatibility is decided separately.

## Rationale

The contract already states semantics without reference to a language. The C
ABI is thin enough to stand for it: each function checks and converts its
arguments, contains panics, and calls `connector-sdk`'s runtime, which owns
dispatch, option validation, lifetimes, deadlines, and cancellation
([Connector API implementation](../connector-sdk.md#connector-api-implementation)).
A binding over it therefore adds a representation, not semantics.

The library holds process-wide state: its settings, its driver managers, and
whether it is initialized. Rust libraries have no stable ABI between them, so a
binding that called the Rust API would link its own copy of the Connectors and
that state. A JVM or Python process that also loads the DuckDB extension would
then hold two. Calling the C ABI keeps one copy with today's library.

Keeping language-specific code out of `libconnector_api` keeps it one artifact
for every caller: adding a language adds a binding, not a change to the
library or its exports.

The cost is that a binding converts results twice, from the runtime's types to
the C structures and from those to its language's objects, and checks the C
structures it reads, because a library of another build could fill them
differently.

## Calling the Rust API later

A binding may later call the Rust API directly, as an internal change that
keeps its public API. That needs the library's process-wide state to become
state of each library instance, so that a binding's copy and the C ABI's copy
can live in one process, and the contract's rule of one library per process to
be relaxed accordingly. Process-wide resources outside the library, such as the
ADBC and ODBC driver managers and the log destination, must be checked for
conflicts between copies first. The Java binding's option to load an existing
`libconnector_api` file then has no purpose and is deprecated.

## Alternatives not taken

- **Building the JNI layer into `libconnector_api`.** It would avoid the second
  conversion, but put language-specific code and exports into the library that
  every caller loads.
- **A binding that links the Connectors through the Rust API now.** It needs no
  C structures, but gives a process two libraries beside the DuckDB
  extension until the state is per instance.
- **The Java Foreign Function and Memory API over the C ABI.** It needs no
  native layer, but requires Java 22, which Spark's and other callers' runtimes
  do not guarantee.
