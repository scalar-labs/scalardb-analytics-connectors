# Getting started

The connectors are part of [ScalarDB Analytics](./glossary.md#scalardb-analytics),
whose other components, such as its catalogs and query engines, reach data
sources through them. You do not need ScalarDB Analytics to use the
connectors: the DuckDB extension, which this guide installs, uses them on
their own. The guide then queries a PostgreSQL Data Source[^data-source] from
the DuckDB CLI.

What the connectors bring to your query engine:

- One type and one comparison meaning for each column, whatever the source.
- Filters that run at the source when the source compares the same way.
- What each source declares about its tables, along with the data.

See [Why use these connectors](../connectors.md#why-use-these-connectors).

::: info Before you start
- **DuckDB v1.5.6, exactly.** The extension uses DuckDB's C++ API, so it
  works with no other DuckDB version.
- **A supported platform:** `osx_arm64`, `linux_amd64`, or `linux_arm64`. The
  connectors in each platform's package are listed in
  [Available connectors](../connectors.md#available-connectors).
- **A PostgreSQL server you can reach, with a table to query.** The example
  at the end of this guide reads one.
:::

[^data-source]: A Data Source is one source you configure with connection
    options, such as one PostgreSQL database or one Salesforce org. DuckDB
    attaches each Data Source as one catalog.

## Install the package

Download the package for your platform from
[GitHub Releases](https://github.com/scalar-labs/scalardb-analytics-connectors/releases):
`scalardb-analytics-connectors-<version>-<platform>.tgz`.

| Platform | Requirement |
| --- | --- |
| `osx_arm64` | None beyond system libraries |
| `linux_amd64`, `linux_arm64` | glibc 2.28 or later |

Unpack it anywhere. Apart from the dependencies the next section fetches,
it needs only system libraries:

```sh
tar -xzf scalardb-analytics-connectors-<version>-<platform>.tgz
cd scalardb-analytics-connectors-<version>-<platform>
```

::: details What the package contains
| Directory | Contents |
| --- | --- |
| `lib/` | The connector API library, which contains every connector built for your platform, and the native libraries it links. Dependencies whose licenses allow it are included; `bin/fetch-dependencies` fetches the others. |
| `duckdb/` | The DuckDB v1.5.6 loadable extension, which finds `../lib` |
| `spark/` | The Spark adapter's jar for each Spark line, which carries the native libraries of every platform ([Using with Spark](./spark.md#getting-the-jar)) |
| `adbc-drivers/` | The ADBC drivers that ship, with their manifests |
| `odbc-drivers/` | The ODBC drivers, each in its own directory with the libraries it needs beyond the system |
| `downloads/` | A manifest for each dependency the package may not carry |
| `bin/` | `fetch-dependencies`, which fetches those dependencies from their vendors |
| `include/` | The C header of the connector API library |
| `LICENSES/` | The license texts of everything in the package, and where to obtain the source code a license requires to be available |

A directory is present when a connector in the package uses it.
:::

## Fetch the dependencies the package cannot carry

Some dependencies have licenses that do not let the package carry them. You
fetch each one after you read and accept its license.

The SQL Server through ODBC connector, which the Linux packages contain, needs
the Microsoft ODBC Driver 18 for SQL Server:

```sh
bin/fetch-dependencies list                               # each dependency, what uses it, its license URL, and whether it is fetched
bin/fetch-dependencies license msodbcsql18                # read its license
bin/fetch-dependencies fetch msodbcsql18 --accept-license # fetch it, accepting its license
```

`fetch` fetches nothing without `--accept-license`.

::: tip
The other connectors need nothing more.
:::

## Load the DuckDB extension

The extension is built for DuckDB v1.5.6 and is
[unsigned](./glossary.md#unsigned-extension), so DuckDB must allow unsigned
extensions. With the DuckDB CLI:

```sh
duckdb -unsigned
```

```sql
LOAD 'duckdb/scalardb_analytics_connectors.duckdb_extension';
```

The extension uses the package's `adbc-drivers` and `odbc-drivers`
directories. To use other directories, see
[Driver directories](./duckdb.md#driver-directories).

## Attach a Data Source and query it

The first argument of ATTACH, here `'postgresql'`, names the connector. `AS`
names the catalog, and the other options are the connector's connection
options:

```sql
ATTACH 'postgresql' AS pg (TYPE scalardb_analytics_connectors,
    host '127.0.0.1', port 5432, database 'postgres', user 'postgres', password '...');
SELECT * FROM pg.public.orders WHERE id = 1;
```

The catalog is read-only, and its schemas are the Data Source's namespaces,
such as PostgreSQL schemas. DuckDB pushes the filter and the projection down
to PostgreSQL when the connector can run them there
([Pushdown](./pushdown.md)).

::: tip Where source metadata is available today
Each connector also returns what the source declares about a table, such as
its comments and keys ([Source metadata](./source-metadata.md)). The DuckDB
extension does not expose it. Today it is available through the C API of the
[connector API library](./glossary.md#connector-api-library), whose header
the package carries in `include/`. Within ScalarDB Analytics, it is intended
for the [Semantic Catalog](./glossary.md#semantic-catalog-component).
:::

## Next steps

| To | Read |
| --- | --- |
| Keep credentials out of statements, attach several Data Sources from a file, and set request timeouts | [Using with DuckDB](./duckdb.md) |
| Query Data Sources from Spark | [Using with Spark](./spark.md) |
| Look up a connector's connection options, type mapping, and pushdown | [Connectors](../connectors.md) |
| Learn how types and comparisons stay the same across sources | [Analytics types](./analytics-types.md) |
| Learn what each source declares about its tables | [Source metadata](./source-metadata.md) |
| Learn which work runs at the source | [Pushdown](./pushdown.md) |
| Look up a term | [Glossary](./glossary.md) |
