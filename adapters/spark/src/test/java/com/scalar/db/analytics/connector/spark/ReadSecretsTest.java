package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/**
 * The value of the test Connector's secret option, {@code token}, which reads carry to Spark's
 * executors, appears in no plan, description, {@code toString}, message, stack trace, or log line
 * of a read, in a JVM of its own.
 */
class ReadSecretsTest {
  private static final String SECRET = TestCatalogs.TOKEN;

  @Test
  void noReadShowsAnOptionValue(@TempDir Path directory) throws Exception {
    Map<String, String> conf =
        new HashMap<>(TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-read-secrets")));
    conf.putAll(TestCatalogs.behaviorConf("b", TestCatalogs.options("spark-read-secrets")));
    try (LocalSpark spark = LocalSpark.start(directory, conf)) {
      StringWriter log = TestCatalogs.captureLog();
      List<String> planDescriptions = Collections.synchronizedList(new ArrayList<>());
      spark
          .session
          .sparkContext()
          .addSparkListener(
              new SparkListener() {
                @Override
                public void onOtherEvent(SparkListenerEvent event) {
                  if (event instanceof SparkListenerSQLExecutionStart) {
                    planDescriptions.add(
                        ((SparkListenerSQLExecutionStart) event).physicalPlanDescription());
                  }
                }
              });
      List<String> shown = new ArrayList<>();

      Dataset<Row> query =
          spark.session.sql("SELECT i32, txt FROM cat.test.public.values WHERE i32 > 1");
      assertEquals(1, query.collectAsList().size());
      for (String mode : new String[] {"simple", "extended", "codegen", "cost", "formatted"}) {
        shown.add(
            query
                .queryExecution()
                .explainString(org.apache.spark.sql.execution.ExplainMode.fromString(mode)));
      }
      shown.add(query.queryExecution().toString());
      shown.add(query.queryExecution().executedPlan().toJSON());
      String simple = query.queryExecution().executedPlan().toString();
      assertTrue(simple.contains("ScalarDBAnalyticsScan cat.test.public.values"), simple);

      // The scan's parts, as Spark holds them.
      SparkConnectorCatalog catalog =
          (SparkConnectorCatalog) spark.session.sessionState().catalogManager().catalog("cat");
      Scan scan =
          ((SupportsRead)
                  catalog.loadTable(Identifier.of(new String[] {"test", "public"}, "values")))
              .newScanBuilder(CaseInsensitiveStringMap.empty())
              .build();
      Batch batch = scan.toBatch();
      shown.add(scan.toString());
      shown.add(scan.description());
      shown.add(batch.toString());
      shown.add(batch.createReaderFactory().toString());
      shown.add(batch.planInputPartitions()[0].toString());
      shown.add(catalog.configuration().toString());
      // The factory does carry the options, to the executors.
      ByteArrayOutputStream serialized = new ByteArrayOutputStream();
      try (ObjectOutputStream out = new ObjectOutputStream(serialized)) {
        out.writeObject(batch.createReaderFactory());
      }
      assertTrue(
          new String(serialized.toByteArray(), StandardCharsets.ISO_8859_1).contains(SECRET));

      // Failed reads and planning, on the executor and the driver.
      shown.add(failure(() -> spark.session.sql("SELECT * FROM b.x.fail").collect()));
      shown.add(failure(() -> spark.session.sql("SELECT * FROM b.`fail-after`.`1`").collect()));
      shown.add(failure(() -> spark.session.sql("SELECT * FROM b.x.`panic-planning`").collect()));
      shown.add(failure(() -> spark.session.sql("SELECT * FROM b.x.unknown").collect()));

      spark.session.sparkContext().listenerBus().waitUntilEmpty();
      assertFalse(planDescriptions.isEmpty());
      shown.addAll(planDescriptions);
      for (String text : shown) {
        assertFalse(text.contains(SECRET), text);
      }
      String logged = log.toString();
      assertFalse(logged.contains(SECRET), logged);
    }
  }

  /** Returns the message and stack trace, with causes, of the operation's failure. */
  private static String failure(Executable operation) {
    Throwable error = assertThrows(Throwable.class, operation);
    StringWriter trace = new StringWriter();
    error.printStackTrace(new PrintWriter(trace));
    return error + "\n" + trace;
  }
}
