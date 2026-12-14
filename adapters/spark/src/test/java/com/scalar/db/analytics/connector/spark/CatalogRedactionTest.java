package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.StringWriter;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A catalog warns of a secret option whose key {@code spark.redaction.regex} does not match, since
 * Spark then shows its value in its UI and event log, in a JVM of its own.
 */
class CatalogRedactionTest {
  private static final String WARNING =
      "WARN com.scalar.db.analytics.connector.spark.SparkConnectorCatalog:"
          + " spark.sql.catalog.%s.option.token holds a secret of Connector test, but"
          + " spark.redaction.regex does not match its key";

  @Test
  void theDefaultIsSparks() throws Exception {
    // org.apache.spark.internal.config.SECRET_REDACTION_PATTERN, an internal entry.
    Class<?> config = Class.forName("org.apache.spark.internal.config.package$");
    Object entry =
        config.getMethod("SECRET_REDACTION_PATTERN").invoke(config.getField("MODULE$").get(null));
    assertEquals(
        CatalogConfiguration.REDACTION_REGEX_KEY, entry.getClass().getMethod("key").invoke(entry));
    assertEquals(
        CatalogConfiguration.DEFAULT_REDACTION_REGEX,
        entry.getClass().getMethod("defaultValueString").invoke(entry));
  }

  @Test
  void aSecretOptionThatSparkDoesNotRedactIsNamed(@TempDir Path directory) {
    Map<String, String> conf = new HashMap<>();
    conf.putAll(TestCatalogs.sparkConf("matched", TestCatalogs.options("spark-redaction")));
    conf.putAll(TestCatalogs.sparkConf("unmatched", TestCatalogs.options("spark-redaction")));
    // Spark's default matches "token"; this pattern matches it only in catalog "matched".
    conf.put("spark.redaction.regex", "(?i)password|catalog[.]matched[.]option[.]token");
    try (LocalSpark spark = LocalSpark.start(directory, conf)) {
      StringWriter log = TestCatalogs.captureLog();
      assertEquals(
          List.of("test"),
          spark.session.sql("SHOW NAMESPACES IN unmatched").collectAsList().stream()
              .map(row -> row.getString(0))
              .collect(Collectors.toList()));
      spark.session.sql("SHOW NAMESPACES IN matched").collect();
      String logged = log.toString();
      assertTrue(logged.contains(String.format(WARNING, "unmatched")), logged);
      assertFalse(logged.contains(String.format(WARNING, "matched")), logged);
      assertTrue(logged.contains("Opened the Data Source of catalog matched"), logged);
      assertFalse(logged.contains(TestCatalogs.TOKEN), logged);
    }
  }
}
