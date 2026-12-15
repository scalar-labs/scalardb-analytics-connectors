package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;

/** Reading a catalog's options from what Spark passes to {@code initialize}. */
class CatalogConfigurationTest {
  private static CatalogConfiguration read(String... pairs) {
    Map<String, String> options = new LinkedHashMap<>();
    for (int i = 0; i < pairs.length; i += 2) {
      options.put(pairs[i], pairs[i + 1]);
    }
    return CatalogConfiguration.read("cat", new CaseInsensitiveStringMap(options));
  }

  private static String failure(String... pairs) {
    return assertThrows(IllegalArgumentException.class, () -> read(pairs)).getMessage();
  }

  @Test
  void theConnectorAndItsOptionsAreRead() {
    CatalogConfiguration configuration =
        read("connector", "postgresql", "option.host", "db", "option.sslMode", "require");
    assertEquals("postgresql", configuration.connector);
    // An option keeps its name as spelled.
    assertEquals(Map.of("host", "db", "sslMode", "require"), configuration.options);
    assertEquals(CatalogConfiguration.DEFAULT_CONNECTION_TIMEOUT, configuration.connectionTimeout);
    assertEquals(CatalogConfiguration.DEFAULT_METADATA_TIMEOUT, configuration.metadataTimeout);
  }

  @Test
  void theCatalogsOwnKeysMatchInAnyCase() {
    CatalogConfiguration configuration =
        read(
            "CONNECTOR", "test",
            "Option.label", "x",
            "connectiontimeout", "5s",
            "METADATATIMEOUT", "1500");
    assertEquals("test", configuration.connector);
    assertEquals(Map.of("label", "x"), configuration.options);
    assertEquals(Duration.ofSeconds(5), configuration.connectionTimeout);
    assertEquals(Duration.ofMillis(1500), configuration.metadataTimeout);
  }

  @Test
  void timeoutsAreSparkTimeStrings() {
    assertEquals(
        Duration.ofMinutes(2),
        read("connector", "test", "metadataTimeout", "2min").metadataTimeout);
    assertEquals(
        Duration.ofMillis(250),
        read("connector", "test", "connectionTimeout", " 250ms ").connectionTimeout);
  }

  @Test
  void invalidOptionsAreNamedByKeyNotValue() {
    assertEquals(
        "spark.sql.catalog.cat.connector must name the Connector of the catalog",
        failure("option.label", "x"));
    assertEquals(
        "spark.sql.catalog.cat.connector must name the Connector of the catalog",
        failure("connector", ""));
    for (String value : new String[] {"0", "-1s", "soon-secret", "", "5 parsecs"}) {
      String message = failure("connector", "test", "metadataTimeout", value);
      assertEquals(
          "spark.sql.catalog.cat.metadataTimeout must be a positive time, such as 30s, 500ms, or a"
              + " number of milliseconds",
          message);
    }
    // A typo is refused rather than ignored, and its value is not shown.
    String typo = failure("connector", "test", "opton.password", "secret-value");
    assertEquals(
        "spark.sql.catalog.cat.opton.password is not an option of a ScalarDB Analytics catalog; a"
            + " connection option is set with spark.sql.catalog.cat.option.<name>",
        typo);
    assertEquals(
        "spark.sql.catalog.cat.option. is not an option of a ScalarDB Analytics catalog; a"
            + " connection option is set with spark.sql.catalog.cat.option.<name>",
        failure("connector", "test", "option.", "x"));
  }

  @Test
  void toStringShowsNoOptionValue() {
    String text =
        read("connector", "test", "option.label", "x", "option.token", TestCatalogs.TOKEN)
            .toString();
    assertFalse(text.contains(TestCatalogs.TOKEN), text);
    assertEquals(
        "CatalogConfiguration{connector=test, options=[label, token], connectionTimeout=PT30S,"
            + " metadataTimeout=PT1M, readTimeout=PT24H}",
        text);
  }

  @Test
  void secretOptionsWhoseKeysSparkDoesNotRedactAreNamed() {
    // Two built-in connectors, each with a secret option; only the one handling "sf" counts.
    String staticInformation =
        "{\"static_information_version\":1,\"connectors\":["
            + "{\"name\":\"pg\",\"connectors\":[\"postgresql\"],\"options\":["
            + "{\"key\":\"private_key\",\"secret\":true}]},"
            + "{\"name\":\"salesforce\",\"connectors\":[\"sf\"],\"options\":["
            + "{\"key\":\"client_id\",\"secret\":false},"
            + "{\"key\":\"client_secret\",\"secret\":true},"
            + "{\"key\":\"private_key\",\"secret\":true},"
            + "{\"key\":\"refresh_token\",\"secret\":true}]}]}";
    Pattern sparkDefault = Pattern.compile(CatalogConfiguration.DEFAULT_REDACTION_REGEX);
    CatalogConfiguration salesforce =
        read(
            "connector", "sf",
            "option.client_id", "id",
            "option.client_secret", "s",
            "option.private_key", "k");
    // client_secret matches "secret"; private_key matches nothing; refresh_token is not set.
    assertEquals(
        List.of("spark.sql.catalog.cat.option.private_key"),
        salesforce.unredactedSecretKeys("cat", staticInformation, sparkDefault));
    assertEquals(
        List.of(),
        salesforce.unredactedSecretKeys(
            "cat", staticInformation, Pattern.compile(CatalogConfiguration.DEFAULT_REDACTION_REGEX
                + "|private_key")));
    assertEquals(
        List.of(
            "spark.sql.catalog.cat.option.client_secret",
            "spark.sql.catalog.cat.option.private_key"),
        salesforce.unredactedSecretKeys("cat", staticInformation, Pattern.compile("password")));
    // A Connector the information does not hold has no secrets to name.
    assertEquals(
        List.of(),
        read("connector", "other", "option.private_key", "k")
            .unredactedSecretKeys("cat", staticInformation, sparkDefault));
  }
}
