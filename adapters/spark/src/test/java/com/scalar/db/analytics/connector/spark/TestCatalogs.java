package com.scalar.db.analytics.connector.spark;

import java.io.StringWriter;
import java.util.HashMap;
import java.util.Map;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * Catalogs of the SDK's test Connector, whose catalog {@code TestCatalog} in {@code
 * crates/connector-sdk/src/test_connector.rs} describes: namespaces {@code [test, public]} and
 * {@code [test, sales]}, an unreadable range {@code [test, restricted]}, and tables named for their
 * state or behavior.
 */
final class TestCatalogs {
  /** The value of the test Connector's secret option, {@code token}. */
  static final String TOKEN = "t0ken-that-must-not-leak";

  private TestCatalogs() {}

  /** The options of a catalog of the test Connector, with the token, plus {@code extra}. */
  static Map<String, String> options(String label, String... extra) {
    Map<String, String> options = new HashMap<>();
    options.put("connector", "test");
    options.put("option.label", label);
    options.put("option.token", TOKEN);
    for (int i = 0; i < extra.length; i += 2) {
      options.put(extra[i], extra[i + 1]);
    }
    return options;
  }

  /** The Spark configuration registering a catalog with {@code options}. */
  static Map<String, String> sparkConf(String catalog, Map<String, String> options) {
    Map<String, String> conf = new HashMap<>();
    conf.put("spark.sql.catalog." + catalog, SparkConnectorCatalog.class.getName());
    options.forEach((key, value) -> conf.put("spark.sql.catalog." + catalog + "." + key, value));
    return conf;
  }

  /** The Spark configuration registering a {@link BehaviorCatalog} with {@code options}. */
  static Map<String, String> behaviorConf(String catalog, Map<String, String> options) {
    Map<String, String> conf = sparkConf(catalog, options);
    conf.put("spark.sql.catalog." + catalog, BehaviorCatalog.class.getName());
    return conf;
  }

  /** Initializes a catalog as Spark does, in a JVM where Spark runs. */
  static SparkConnectorCatalog open(String name, Map<String, String> options) {
    SparkConnectorCatalog catalog = new SparkConnectorCatalog();
    catalog.initialize(name, new CaseInsensitiveStringMap(options));
    return catalog;
  }

  /** Captures every log line from now on, the adapter's at DEBUG and the rest at INFO. */
  static StringWriter captureLog() {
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
