package com.scalar.db.analytics.connector.spark;

import java.util.HashMap;
import java.util.Map;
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

  /** Initializes a catalog as Spark does, in a JVM where Spark runs. */
  static SparkConnectorCatalog open(String name, Map<String, String> options) {
    SparkConnectorCatalog catalog = new SparkConnectorCatalog();
    catalog.initialize(name, new CaseInsensitiveStringMap(options));
    return catalog;
  }
}
