# ScalarDB Analytics Connector

This repository contains the language-neutral connector contract, the Rust
connector SDK, Connectors, the C API library that assembles
them, and the Query Engine adapters that call it. The shared Analytics type model and its Arrow schema conversion are
implemented. The shared connector planning and execution boundaries are also
implemented, and the PostgreSQL connector
([crates/connectors/postgresql](crates/connectors/postgresql/README.md)), the
MySQL connector ([crates/connectors/mysql](crates/connectors/mysql/README.md)),
the Salesforce connector
([crates/connectors/salesforce](crates/connectors/salesforce/README.md)), the
DynamoDB connector
([crates/connectors/dynamodb](crates/connectors/dynamodb/README.md)),
the SQL Server through ODBC connector
([crates/connectors/sqlserver-odbc](crates/connectors/sqlserver-odbc/README.md)),
and the Oracle connector
([crates/connectors/oracle](crates/connectors/oracle/README.md)) are
implemented on them.
The C API library includes a Connector when it is built with that Connector's
feature, such as `cargo build -p connector-api --features postgresql`. The
DuckDB adapter attaches Data Sources to DuckDB through that library
([adapters/duckdb](adapters/duckdb/README.md)), and the Java binding calls it
from the JVM through a separate JNI library
([bindings/java](bindings/java/README.md)). The Spark adapter, in progress,
builds on the Java binding ([adapters/spark](adapters/spark/README.md)).

## Workspace layout

```text
crates/analytics-types/    Analytics types and Arrow type representation
crates/connector-sdk/      Data Source-independent connector processing
crates/connector-adbc/     ADBC access implementation
crates/connector-odbc/     ODBC access implementation
crates/connector-sql/      Shared SQL-family processing
crates/connectors/         Connector implementations
crates/connector-api/      C API implementation and connector assembly
crates/connector-api-jni/  JNI layer of the Java binding, a caller of the C API
adapters/duckdb/           DuckDB Query Engine adapter (C++, CMake), outside the Cargo workspace
adapters/spark/            Spark Query Engine adapter (Java, a project of the root Gradle build), outside the Cargo workspace
bindings/java/             Java binding of the C API (Java, a project of the root Gradle build), outside the Cargo workspace
packaging/                 Distribution package build and check
```

Dependencies point inward in this order:

```text
connector-api -> connector-postgresql -> connector-sql --> connector-sdk -> analytics-types
             |                       +-> connector-adbc -> connector-sdk
             +-> connector-mysql ------> connector-sql
             +-> connector-salesforce -> connector-salesforce-client
             |                        +------------------> connector-sdk
             +-> connector-dynamodb ---------------------> connector-sdk
             +-> connector-sqlserver-odbc -> connector-sql
             |                         +-> connector-odbc -> connector-sdk
             +-> connector-oracle -----> connector-sql
             |                     +-> connector-odbc
             +-> connector-sdk -----------------------------------> analytics-types
connector-odbc -> connector-sdk
```

Connector crates do not depend on one another. Native dependencies belong in
ADBC driver artifacts, not in `connector-sdk` or a connector crate; the
exception is the ODBC driver manager that `connector-odbc` links. Adapters
call the C API that `connector-api` exports and depend on no crate.

Developer documentation starts at [docs/architecture.md](docs/architecture.md).
It explains the repository boundaries and links to the connector contract, the
shared Analytics type model, plan-pushdown model, type mappings, the connector SDK
design, and implementation conventions.

## Development

The Nix flake is the source of the development toolchain. Its default shell
provides the lock-file-pinned stable Rust toolchain, Clang, Protobuf tooling,
the DuckDB adapter's C++ build inputs and DuckDB CLI (DuckDB from its release
files), unixODBC and the
PostgreSQL ODBC driver for `connector-odbc` and its tests, the Microsoft ODBC
Driver 18 for SQL Server for the SQL Server through ODBC connector's tests,
the Oracle Instant Client ODBC driver for the Oracle connector's tests, which
are the two unfree packages the flake allows, and repository utilities.

The shells build and test with what the distribution package ships and is
built with ([Packaging](packaging/README.md)), taken from the same files, so
that what passes in development is what the package runs. The ADBC drivers,
the prebuilt protobuf, unixODBC, MIT Kerberos, and OpenSSL, and on Linux the
SQL Server ODBC driver are read from the package's pins in
`packaging/dependencies.json`, so a change to a pin reaches both. Nothing is
taken from Homebrew. The shells differ from the package only where it cannot
be followed, and `nix/` explains each difference where it is set up: what the
package does not provide, such as the test-only PostgreSQL ODBC driver, the
Oracle Instant Client, which users install themselves, and the SQL Server ODBC
driver on macOS; and the libraries a host provides to the package, which
Nix-built processes do not find.

Enter it directly or let direnv load it:

```sh
nix develop
# or
direnv allow
```

The workspace uses Rust 2024 and declares Rust 1.94.1 as its minimum supported
version, which the AWS SDK for Rust that the DynamoDB connector reads through
requires. The `msrv` shell supplies exactly Rust 1.94.1. Run the same checks as
CI through the flake. The PostgreSQL and MySQL connectors' tests, the library's
tests with their `postgresql` and `mysql` features, and `connector-odbc`'s tests
also need Docker, which they use to start a PostgreSQL or MySQL server; the
SQL Server through ODBC and Oracle connectors' tests use it to start a SQL
Server or an Oracle Database, and the DynamoDB connector's tests to start
DynamoDB Local:

```sh
nix develop --command cargo fmt --all -- --check
nix develop --command cargo build --workspace --all-targets
nix develop --command cargo test --workspace --all-features
nix develop --command cargo clippy --workspace --all-targets --all-features -- -D warnings
nix develop --command cargo deny check bans licenses
nix develop .#msrv --command cargo build --workspace --all-targets
nix develop .#msrv --command cargo test --workspace
```

The DuckDB adapter's tests and the Java binding's tests share one build of the
C API library, the test library, with the Connectors they open:
`cargo build-test-library` (`.cargo/config.toml`) builds it into
`target/test-library`, and both builds run it. The DuckDB adapter's PostgreSQL
tests also need Docker:

```sh
nix develop --command cmake -S adapters/duckdb -B target/duckdb-adapter -G Ninja
nix develop --command cmake --build target/duckdb-adapter
nix develop --command ctest --test-dir target/duckdb-adapter --output-on-failure
```

The Gradle build runs from the repository root (`settings.gradle.kts`) with the
development shell's Gradle; there is no wrapper. The Java binding is the
project `:scalardb-analytics-connector`, built by its path. Its build builds
the test library and the JNI library and runs the Java tests against them:

```sh
nix develop --command gradle :scalardb-analytics-connector:build
```

The Spark adapter is the project `:scalardb-analytics-connectors-spark`, which
depends on the binding's project and uses the binding's test libraries. Its
build tests the adapter on each Spark release line in local mode:

```sh
nix develop --command gradle :scalardb-analytics-connectors-spark:build
```

## Documentation site

The [documentation site](https://scalar-labs.github.io/scalardb-analytics-connectors/)
is for users of the connectors. Its pages live under `site/` and are written
for that reader; it does not render this README or `docs/`, which are for
developers of this repository. For user-facing content, such as each
connector's options and type mapping, the site is the source of truth.
`site/WRITING.md` records how the site is written. The site also provides
`llms.txt`, `llms-full.txt`, and the Markdown of each page for LLMs. It is
built with VitePress in the flake's `docs` shell, and CI deploys it to GitHub
Pages on each `main` push (`.github/workflows/docs.yml`):

```sh
nix develop .#docs --command pnpm --dir site install --frozen-lockfile
nix develop .#docs --command pnpm --dir site dev      # serve with live reload
nix develop .#docs --command pnpm --dir site build    # what CI runs; dead links fail it
```

## Distribution package

Each release ships one self-contained package per platform, `osx_arm64`,
`linux_amd64`, and `linux_arm64`:
`scalardb-analytics-connectors-<version>-<platform>.tgz`. It works wherever it
is unpacked and needs only system libraries; the Linux packages need glibc 2.28
or later.

```text
lib/           The connector API library, with the connectors whose dependencies ship,
               and the native libraries it links that ship
duckdb/        The DuckDB v1.5.6 loadable extension, which finds ../lib
spark/         The Spark adapter's jar for each Spark line, each with the native
               libraries of every platform
adbc-drivers/  The ADBC drivers that ship, with their manifests
odbc-drivers/  The ODBC drivers, each in its own directory with the libraries it
               needs beyond the system
downloads/     A manifest for each dependency the package may not carry
bin/           fetch-dependencies, which fetches those dependencies from their
               vendors
include/       The C header of the connector API library
LICENSES/      The license texts of everything in the package, and where to
               obtain the source code a license requires to be available
```

A directory is present when a connector in the package uses it. The extension
uses the package's `adbc-drivers` and `odbc-drivers` unless
`SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY` or
`SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY` names another directory
([Entry points](adapters/duckdb/README.md#entry-points)).

A dependency whose license does not let the package carry it is fetched by
the user, who names it and accepts its license:

```sh
bin/fetch-dependencies list                              # what can be fetched, what uses it, and whether it is
bin/fetch-dependencies license <name>                    # read its license
bin/fetch-dependencies fetch <name> --accept-license     # accept it and fetch the dependency
```

CI builds and checks the package of every platform for each pull request and
`main` push and keeps it as a workflow artifact
(`.github/workflows/package.yml`). Pushing a tag `v<version>` that equals the
workspace version publishes the packages as a GitHub Release, whose notes
are that version's section of `CHANGELOG.md`. After the release, roll over
the `Next release` milestone as described in
[Issue workflow](docs/issue-workflow.md#at-each-release). What the packages
ship is described in [Packaging](packaging/README.md). The packages are
built with `packaging/package.sh`: on macOS in the flake's `package` shell,
which holds only what that script needs, and for Linux in
a manylinux_2_28 container that `packaging/linux/package.sh` starts with
Docker, for the Docker engine's architecture. The Spark adapter's jars carry
every platform's native libraries, so they are assembled once all platforms
are built and then added to each package
([Spark adapter jars](packaging/README.md#spark-adapter-jars)). Each package is
checked unpacked on its own platform with `packaging/test/run-check.sh`, as CI
does; from a host that is not Linux, `packaging/linux/check.sh` runs that
check on a Linux package in the same manylinux_2_28 image with Docker:

```sh
# macOS arm64
nix develop .#package --command packaging/package.sh
# Linux, on a host whose Docker engine runs Linux containers
packaging/linux/package.sh
# The Spark adapter's jars, with every platform's target/dist/spark-natives/ in one directory
nix develop .#spark-package --command packaging/spark-jars.sh target/dist/spark-natives target/spark-jars
packaging/add-spark-jars.sh target/dist/scalardb-analytics-connectors-<version>-<platform>.tgz target/spark-jars
# Check a package on its platform
packaging/test/run-check.sh target/dist/scalardb-analytics-connectors-<version>-<platform>.tgz
# A Linux package from macOS, through Docker
packaging/linux/check.sh target/dist/scalardb-analytics-connectors-<version>-<platform>.tgz
```

### Versioning

The repository has one [semantic version](https://semver.org), held by
`[workspace.package]` in `Cargo.toml`. Every crate, the connector API library,
and the DuckDB adapter release under it, because the connectors are built into
one library and ship together. Before 1.0, a breaking change increases the
minor version. Why the version follows semantic rather than calendar
versioning is in
[Version the repository with semantic versioning](docs/design/versioning.md).
The changes in each version are recorded in [CHANGELOG.md](CHANGELOG.md).

## License and dependency policy

Repository-authored source code and documentation are licensed under Apache
License 2.0. Cargo packages declare `Apache-2.0` through workspace metadata.
Third-party and native dependencies must retain their own license notices and
be reviewed before distribution; native libraries must not be added to
`connector-sdk` or Connector crates, apart from the ODBC driver manager that
`connector-odbc` links. `deny.toml` states this policy for the
dependencies that ship in the library, and CI enforces it
([Dependency policy check](docs/connector-implementation.md#dependency-policy-check)).
