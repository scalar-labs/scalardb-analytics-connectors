package com.scalar.db.analytics.connector.spark;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

/** Spark in local mode, in the test JVM, which runs its tasks on threads of this JVM. */
final class LocalSpark implements AutoCloseable {
  /** The number of task threads. */
  static final int THREADS = 4;

  final SparkSession session;

  private LocalSpark(SparkSession session) {
    this.session = session;
  }

  /** Starts Spark with the given configuration on top of local defaults. */
  static LocalSpark start(Path directory, Map<String, String> conf) {
    SparkSession.Builder builder =
        SparkSession.builder()
            .appName("spark-adapter-test")
            .master("local[" + THREADS + "]")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.local.dir", directory.resolve("local").toString())
            .config("spark.sql.warehouse.dir", directory.resolve("warehouse").toString());
    conf.forEach(builder::config);
    return new LocalSpark(builder.getOrCreate());
  }

  /**
   * Runs one task per partition, each calling {@link SparkConnectorLibrary#get()} as an executor
   * would, and returns from each the identity of the library it got, or -1 if that library was not
   * initialized.
   */
  List<Integer> libraryInTasks(int partitions) {
    List<Integer> numbers = IntStream.range(0, partitions).boxed().collect(Collectors.toList());
    return JavaSparkContext.fromSparkContext(session.sparkContext())
        .parallelize(numbers, partitions)
        .map(ignored -> {
          var library = SparkConnectorLibrary.get();
          return library.isInitialized() ? System.identityHashCode(library) : -1;
        })
        .collect();
  }

  @Override
  public void close() {
    session.stop();
  }
}
