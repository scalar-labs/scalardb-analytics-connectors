# Using with Spark

The Spark adapter is a jar that connects Apache Spark to the connectors. It
loads the [connector API library](./glossary.md#connector-api-library) in the
Spark driver and in each executor, and initializes it from the Spark
configuration the application starts with.

::: warning In development
This version of the adapter loads and initializes the connector API library
only. It does not yet provide catalogs, so Spark cannot query a Data Source
through it.
:::

::: warning Only Spark 4.0 and 4.1, on Java 17 or later
One jar is built for each Spark release line, 4.0 and 4.1, against Spark 4.0.5
and 4.1.4. Spark 4 is published for Scala 2.13 only, so each jar is for Scala
2.13. The jars target Java 17, the oldest Java that Spark 4 runs on.
:::

## Getting the jar

The distribution package does not carry the Spark adapter yet. Build it from
the repository, in its development shell:

```sh
nix develop --command gradle :scalardb-analytics-connectors-spark:build
```

| Spark line | Jar |
| --- | --- |
| 4.0 | `adapters/spark/build/libs/scalardb-analytics-connectors-spark-4.0_2.13.jar` |
| 4.1 | `adapters/spark/build/libs/scalardb-analytics-connectors-spark-4.1_2.13.jar` |

Use the jar of the Spark line your cluster runs. It carries the adapter and
the Java binding of the connector API library. Spark, Scala, and SLF4J are not
in it, because the cluster provides them.

### Native libraries

The adapter calls two native libraries: the connector API library,
`libconnector_api`, and a JNI library, `libconnector_api_jni`, that calls it.

::: warning The jar does not carry the native libraries yet
The JNI library is always taken from the classpath, and the jar does not
carry it yet for any platform. Until it does, the jar loads only on a
classpath that also holds both libraries of the running platform, as the
resources `com/scalar/db/analytics/connector/native/<platform>/<file>`, where
`<platform>` is `linux-x86_64`, `linux-aarch64`, or `osx-aarch64`.
:::

The adapter opens the `libconnector_api` on the classpath, unless
[`libraryFile`](#library-settings) names another file, such as the
distribution package's `lib/libconnector_api.so`.

::: details Where the native libraries are extracted
Each JVM extracts the libraries it takes from the classpath into a
subdirectory, named by each file's SHA-256, of
`scalardb-analytics-connector-<user>` in `java.io.tmpdir`. The JVM system
property `scalardb.analytics.connector.extractDirectory` names another
directory. The directory must be owned by the user that runs the JVM and
writable by no one else.
:::

### Putting the jar on the classpath

Add the jar when Spark starts, with `--jars`, `spark.jars`, or
`spark.driver.extraClassPath` and `spark.executor.extraClassPath`:

```sh
spark-submit --jars scalardb-analytics-connectors-spark-4.1_2.13.jar ...
```

::: warning Not per session
Do not add the jar to a running session, such as with `ADD JAR` or as a Spark
Connect artifact. The JNI library loads from one class loader per JVM, so the
adapter then fails to load, with a message that says why.
:::

## Library settings

The connector API library's settings apply to the whole process. The adapter
reads them from the Spark configuration the application starts with, such as
`--conf` options or `spark-defaults.conf`:

| Key | Value | When it is not set |
| --- | --- | --- |
| `spark.scalardb.analytics.connectors.adbcDriverDirectory` | The directory from which ADBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`; otherwise none |
| `spark.scalardb.analytics.connectors.odbcDriverDirectory` | The directory from which ODBC drivers are loaded | The environment variable `SCALARDB_ANALYTICS_ODBC_DRIVER_DIRECTORY`; otherwise none |
| `spark.scalardb.analytics.connectors.libraryFile` | An existing `libconnector_api` to open instead of the one on the classpath, such as the distribution package's `lib/libconnector_api.so` | The one on the classpath |

```sh
spark-submit \
  --conf spark.scalardb.analytics.connectors.adbcDriverDirectory=/opt/scalardb-analytics-connectors/adbc-drivers \
  --jars scalardb-analytics-connectors-spark-4.1_2.13.jar ...
```

The environment variables are the ones the
[DuckDB extension](./duckdb.md#driver-directories) reads.

- An empty value counts as not set.
- A relative path is resolved against the working directory of each JVM. On
  YARN or Kubernetes, drivers shipped with `spark.archives` can be named by
  the directory they are unpacked to, which is the same on every executor.
- Each JVM reads the settings once, when it first uses the library. A later
  `SparkContext` in the same JVM uses the library as it was initialized.

::: warning Set the environment variables on the executors too
The driver and each executor read the environment variables of their own
JVM. On a cluster, set them for the executors as well, such as with
`spark.executorEnv.SCALARDB_ANALYTICS_ADBC_DRIVER_DIRECTORY`. The
`spark.scalardb.analytics.connectors.*` keys reach every executor with the
configuration.
:::

::: details Why only the startup configuration
The adapter does not read these keys from the session's SQL configuration.
A SQL user can change that configuration with `SET`, and the driver
directories name native code that the process loads. The settings also apply
to the whole process, so they are not options of one catalog.
:::

When the process has already initialized the library, such as an application
that embeds Spark or the DuckDB extension loaded in the same process, the
adapter uses the library as it is and ignores its own settings. It never
shuts the library down.

::: tip Spark and DuckDB in one process
When the process also loads the DuckDB extension, set `libraryFile` to the
file the extension uses, so that the process holds one instance of the
library. Also set it when an application in the process opened a library file
itself through the Java binding, with `ConnectorLibrary.load`: a JVM opens
one library file.
:::

Each JVM logs the library file and the driver directories at INFO. An
error names the key or environment variable a value came from, never the
path. A failed initialization is not kept: the next use tries again.
