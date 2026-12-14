package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/**
 * The value of the test Connector's secret option, {@code token}, appears in no message, stack
 * trace, {@code toString}, table property, Spark output, or log line of the catalog's operations,
 * in a JVM of its own.
 */
class CatalogSecretsTest {
  private static final String SECRET = TestCatalogs.TOKEN;

  @Test
  void noOperationShowsAnOptionValue(@TempDir Path directory) throws Exception {
    try (LocalSpark spark =
        LocalSpark.start(
            directory,
            TestCatalogs.sparkConf(
                "cat", TestCatalogs.options("spark-secrets", "metadataTimeout", "1s")))) {
      StringWriter log = captureLog();
      List<String> shown = new ArrayList<>();

      shown.addAll(rows(spark, "SHOW NAMESPACES IN cat"));
      shown.addAll(rows(spark, "SHOW TABLES IN cat.test.public"));
      shown.addAll(rows(spark, "DESCRIBE TABLE EXTENDED cat.test.public.orders"));
      shown.addAll(rows(spark, "SHOW TBLPROPERTIES cat.test.public.orders"));
      // Spark refuses the scan, with the analyzed plan in the message.
      shown.add(failure(() -> spark.session.table("cat.test.public.orders")));
      // Spark redacts a configuration value whose key matches spark.redaction.regex, which
      // matches "token".
      shown.addAll(rows(spark, "SET"));
      shown.addAll(rows(spark, "SET -v"));

      SparkConnectorCatalog catalog =
          TestCatalogs.open("direct", TestCatalogs.options("spark-secrets"));
      shown.add(catalog.toString());
      Table orders = catalog.loadTable(Identifier.of(new String[] {"test", "public"}, "orders"));
      shown.add(orders.toString());
      shown.add(orders.name());
      shown.add(orders.properties().toString());

      // Failures, with the secret among the options and in an option that is not secret.
      shown.add(
          failure(() -> catalog.loadTable(Identifier.of(new String[] {"test"}, "fail"))));
      shown.add(
          failure(() -> catalog.loadTable(Identifier.of(new String[] {"test"}, "block"))));
      shown.add(failure(() -> TestCatalogs.open("bad", TestCatalogs.options("fail-open"))));
      shown.add(
          failure(
              () ->
                  TestCatalogs.open(
                      "bad", TestCatalogs.options("x", "option.attempts", SECRET))));
      shown.add(
          failure(
              () ->
                  TestCatalogs.open(
                      "bad", TestCatalogs.options("x", "connector", "nope", "option.x", SECRET))));
      shown.add(
          failure(
              () ->
                  TestCatalogs.open(
                      "bad", TestCatalogs.options("x", "metadataTimeout", SECRET))));
      shown.add(
          failure(
              () -> TestCatalogs.open("bad", TestCatalogs.options("x", "optoin.token", SECRET))));
      shown.add(failure(() -> rows(spark, "SELECT * FROM cat.test.public.fail")));

      for (String text : shown) {
        assertFalse(text.contains(SECRET), text);
      }
      String logged = log.toString();
      assertTrue(logged.contains("Opened the Data Source of catalog cat"), logged);
      assertFalse(logged.contains(SECRET), logged);
    }
  }

  private static List<String> rows(LocalSpark spark, String sql) {
    return spark.session.sql(sql).collectAsList().stream()
        .map(row -> row.mkString("|"))
        .collect(Collectors.toList());
  }

  /** Returns the message and stack trace, with causes, of the operation's failure. */
  private static String failure(Executable operation) {
    Throwable error = assertThrows(Throwable.class, operation);
    StringWriter trace = new StringWriter();
    error.printStackTrace(new PrintWriter(trace));
    return error + "\n" + trace;
  }

  /** Captures every log line from now on, the adapter's at DEBUG and the rest at INFO. */
  private static StringWriter captureLog() {
    StringWriter log = new StringWriter();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    Configuration configuration = context.getConfiguration();
    WriterAppender appender =
        WriterAppender.newBuilder()
            .setName("capture")
            .setTarget(log)
            .setLayout(
                PatternLayout.newBuilder()
                    .withConfiguration(configuration)
                    .withPattern("%p %c: %m%n%ex")
                    .build())
            .build();
    appender.start();
    configuration.addAppender(appender);
    configuration.getRootLogger().addAppender(appender, Level.ALL, null);
    context.updateLoggers();
    Configurator.setRootLevel(Level.INFO);
    Configurator.setLevel("com.scalar.db.analytics.connector", Level.DEBUG);
    return log;
  }
}
