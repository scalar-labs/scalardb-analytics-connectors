# Spark adapter

The Query Engine Adapter for Apache Spark, in Java, on top of the
[Java binding](../../bindings/java). One jar is built per Spark release line,
4.0 and 4.1, for Java 17, the oldest Java that Spark 4 runs on. Spark 4 is
published for Scala 2.13 only, and the adapter's public API has no Scala types.

So far the module only loads and initializes the connector library in a Spark
driver or executor. The catalog, pushdown, and reads follow in the sub-issues
of [#18](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/18).

## Library initialization

The adapter owns the connector library in a Spark driver or executor
([Units and concurrency](../../docs/connector-contract.md#units-and-concurrency)).
The first call of `SparkConnectorLibrary.get()` in a JVM opens the library and
initializes it, and later calls return the same `ConnectorLibrary`. The driver
and each executor initialize their own JVM's library on their first use, so
nothing has to run when the application starts.

- When the library is already initialized, the adapter uses it as it is and
  does not use its own settings. This happens when an application that embeds
  Spark owns the library, or when the DuckDB extension in the same process
  initialized it first. This follows
  [Units an adapter holds](../../docs/adapter-implementation.md#units-an-adapter-holds).
- The adapter never shuts the library down, because Spark never unloads it.
  This is the same as the DuckDB extension.
- A call that fails leaves nothing behind, and the next call tries again.

### Configuration

The library's settings apply to the whole process, so they are application
settings rather than catalog options. The adapter reads them from the
application's `SparkConf` (for example `--conf` or `spark-defaults.conf`), which
the driver and every executor share:

| Key | Value | When unset |
| --- | --- | --- |
| `spark.scalardb.analytics.connectors.adbcDriverDirectory` | The directory from which ADBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`, as for the [DuckDB extension](../duckdb/README.md#entry-points); otherwise none |
| `spark.scalardb.analytics.connectors.odbcDriverDirectory` | The directory from which ODBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY`; otherwise none |
| `spark.scalardb.analytics.connectors.libraryFile` | An existing `libconnector_api` to open instead of the jar's, such as the distribution package's `lib/libconnector_api.so` | The jar's library |

- An environment variable is read in each JVM, so on a cluster it must be set
  for the executors too, for example with `spark.executorEnv.<name>`. The keys
  reach every executor with the configuration.
- An empty value counts as unset.
- A relative path is resolved against the JVM's working directory. On YARN or
  Kubernetes, drivers shipped with `spark.archives` can be named by the
  directory they are unpacked to, which is the same on every executor.
- The settings are read once per JVM. A later `SparkContext` in the same JVM
  uses the library as the first one initialized it.
- The keys are not read from the session's SQL configuration. A SQL user can
  change that configuration with `SET`, and the directories name native code
  that the process loads. A key under `spark.sql.catalog.<name>` would also give
  two catalogs a setting that the process has only once.
- Set `libraryFile` when the process also loads the DuckDB extension. Use the
  file the extension links, so that the process holds one library instance. Also
  set it when an embedding application opened the library with
  `ConnectorLibrary.load`, because the binding opens one library file per JVM.

The log names the library file and the driver directories at INFO. Error
messages name the key or environment variable, but not the path, because they
may reach a SQL user.

### Class loaders

The binding loads its JNI library from one class loader per JVM. Put the jar on
Spark's classpath at startup, with `--jars`, `spark.jars`, or
`spark.{driver,executor}.extraClassPath`. Don't add it per session, for example
with `ADD JAR` in a REPL or as a Spark Connect artifact. With a second class
loader, the library fails to load and the message says why.

## Native libraries

The jar carries the adapter's classes and the binding's classes. The binding
always extracts its JNI library, `libconnector_api_jni`, from the jar. The
platform libraries (`linux_amd64`, `linux_arm64`, `osx_arm64`) are added to
the jar by the distribution package's build
([#69](https://github.com/scalar-labs/scalardb-analytics-connectors/issues/69)),
which builds them for every platform. Until then, the jar can load only on a
classpath that also holds the libraries, as in the tests.

## Building and testing

```sh
nix develop --command gradle :scalardb-analytics-connectors-spark:build
```

- Run from the repository root: the adapter is the project
  `:scalardb-analytics-connectors-spark` of the root Gradle build
  (`settings.gradle.kts`), which has no wrapper, and depends on the binding's
  project, `:scalardb-analytics-connector` (`bindings/java`).
- The build compiles the same sources once per Spark line, against
  `spark-sql_2.13` of that line, which is `compileOnly` because a cluster
  provides Spark, Scala, and SLF4J.
- Each line gets a jar, `build/libs/scalardb-analytics-connectors-spark-<line>_2.13.jar`,
  and a test task, `testSpark40` or `testSpark41`.
- The development shell registers the Java 17 toolchain with Gradle.

The tests run Spark in local mode inside the test JVM, with the JVM options
that Spark's launcher passes on Java 17. They need no Docker.

- **Native libraries:** the tests use the libraries the binding's build makes
  for its own tests: the test library `libconnector_api`, with the SDK's test
  Connector and the PostgreSQL Connector, built by `cargo build-test-library`,
  and `libconnector_api_jni`, both in the repository's `target/test-library`.
- **Coverage:**
  - reading the configuration (keys, environment fallback, empty values,
    relative paths, invalid paths not echoed);
  - initialization on the driver and in tasks, including concurrent first calls;
  - a library that the application already initialized;
  - a configured library file;
  - a `SET` in the session that does not change the settings;
  - failures that are not cached.
- **One JVM per test class**, because loading and initialization are once per
  process. The Gradle task sets both environment variables for the tests.

To add a Spark release line, add it to `sparkLines` in `build.gradle.kts`. CI
builds and tests every line in that map.
