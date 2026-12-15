package com.scalar.db.analytics.connector.spark;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * The options of one catalog, which Spark passes from the keys {@code spark.sql.catalog.<name>.*}:
 * the Connector, its connection options, and the timeouts of the catalog's requests and reads.
 *
 * <p>Connection option values may be credentials, so they appear in no message and no {@link
 * #toString()}: errors name the key. The configuration is serializable because reads carry it to
 * Spark's executors, which open the Data Source with it.
 */
final class CatalogConfiguration implements Serializable {
  private static final long serialVersionUID = 1L;

  /** The key naming the Connector. */
  static final String CONNECTOR_KEY = "connector";

  /** The prefix of each connection option's key; the rest is the option's name. */
  static final String OPTION_PREFIX = "option.";

  /** The key limiting connecting while the Data Source and its sessions open. */
  static final String CONNECTION_TIMEOUT_KEY = "connectionTimeout";

  /** The key limiting each namespace list, table list, and table metadata request. */
  static final String METADATA_TIMEOUT_KEY = "metadataTimeout";

  /** The key limiting each read, from its first pull until its stream ends. */
  static final String READ_TIMEOUT_KEY = "readTimeout";

  /** The Spark key whose pattern selects the configuration values Spark redacts. */
  static final String REDACTION_REGEX_KEY = "spark.redaction.regex";

  /** The default of {@value #REDACTION_REGEX_KEY} on Spark 4.0 and 4.1. */
  static final String DEFAULT_REDACTION_REGEX =
      "(?i)secret|password|token|access[.]?key|credential";

  static final Duration DEFAULT_CONNECTION_TIMEOUT = Duration.ofSeconds(30);
  static final Duration DEFAULT_METADATA_TIMEOUT = Duration.ofSeconds(60);
  static final Duration DEFAULT_READ_TIMEOUT = Duration.ofHours(24);

  final String connector;

  /** The connection options by name, as spelled in the configuration. */
  final Map<String, String> options;

  final Duration connectionTimeout;
  final Duration metadataTimeout;
  final Duration readTimeout;

  private CatalogConfiguration(
      String connector,
      Map<String, String> options,
      Duration connectionTimeout,
      Duration metadataTimeout,
      Duration readTimeout) {
    this.connector = connector;
    this.options = options;
    this.connectionTimeout = connectionTimeout;
    this.metadataTimeout = metadataTimeout;
    this.readTimeout = readTimeout;
  }

  /**
   * Reads the options of the catalog {@code catalog}.
   *
   * @throws IllegalArgumentException if the Connector is missing, a timeout is not a positive time,
   *     or a key is none of the catalog's; the message names the key, not the value
   */
  static CatalogConfiguration read(String catalog, CaseInsensitiveStringMap configuration) {
    String connector = null;
    Map<String, String> options = new LinkedHashMap<>();
    Duration connectionTimeout = DEFAULT_CONNECTION_TIMEOUT;
    Duration metadataTimeout = DEFAULT_METADATA_TIMEOUT;
    Duration readTimeout = DEFAULT_READ_TIMEOUT;
    // The case-sensitive map keeps each option's name as the configuration spells it; the
    // catalog's own keys match in any case, as Spark's configuration keys do.
    for (Map.Entry<String, String> entry : configuration.asCaseSensitiveMap().entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key.equalsIgnoreCase(CONNECTOR_KEY)) {
        connector = value.isEmpty() ? null : value;
      } else if (key.equalsIgnoreCase(CONNECTION_TIMEOUT_KEY)) {
        connectionTimeout = timeout(catalog, key, value);
      } else if (key.equalsIgnoreCase(METADATA_TIMEOUT_KEY)) {
        metadataTimeout = timeout(catalog, key, value);
      } else if (key.equalsIgnoreCase(READ_TIMEOUT_KEY)) {
        readTimeout = timeout(catalog, key, value);
      } else if (key.regionMatches(true, 0, OPTION_PREFIX, 0, OPTION_PREFIX.length())
          && key.length() > OPTION_PREFIX.length()) {
        options.put(key.substring(OPTION_PREFIX.length()), value);
      } else {
        throw new IllegalArgumentException(
            fullKey(catalog, key)
                + " is not an option of a ScalarDB Analytics catalog; a connection option is set"
                + " with "
                + fullKey(catalog, OPTION_PREFIX + "<name>"));
      }
    }
    if (connector == null) {
      throw new IllegalArgumentException(
          fullKey(catalog, CONNECTOR_KEY) + " must name the Connector of the catalog");
    }
    return new CatalogConfiguration(
        connector,
        Collections.unmodifiableMap(options),
        connectionTimeout,
        metadataTimeout,
        readTimeout);
  }

  /** Reads a positive time, such as {@code 30s}, {@code 500ms}, or a number of milliseconds. */
  private static Duration timeout(String catalog, String key, String value) {
    Optional<Long> milliseconds;
    try {
      milliseconds = Optional.of(JavaUtils.timeStringAsMs(value.trim()));
    } catch (NumberFormatException e) {
      milliseconds = Optional.empty();
    }
    if (milliseconds.isEmpty() || milliseconds.get() <= 0) {
      throw new IllegalArgumentException(
          fullKey(catalog, key)
              + " must be a positive time, such as 30s, 500ms, or a number of milliseconds");
    }
    return Duration.ofMillis(milliseconds.get());
  }

  /**
   * Returns the full keys of the options set here that the Connector marks as secret in the
   * library's static information but that {@code redaction}, Spark's {@value #REDACTION_REGEX_KEY},
   * does not match. Spark redacts a configuration value when the pattern is found in its key, so
   * Spark's UI Environment tab and event log show these options' values.
   */
  List<String> unredactedSecretKeys(String catalog, String staticInformation, Pattern redaction) {
    JsonNode document;
    try {
      document = new ObjectMapper().readTree(staticInformation);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("the library's static information is not JSON", e);
    }
    List<String> keys = new ArrayList<>();
    for (JsonNode builtIn : document.path("connectors")) {
      boolean handles = false;
      for (JsonNode handled : builtIn.path("connectors")) {
        handles |= handled.asText().equals(connector);
      }
      if (!handles) {
        continue;
      }
      for (JsonNode option : builtIn.path("options")) {
        String key = option.path("key").asText();
        String fullKey = fullKey(catalog, OPTION_PREFIX + key);
        if (option.path("secret").asBoolean(false)
            && options.containsKey(key)
            && !redaction.matcher(fullKey).find()) {
          keys.add(fullKey);
        }
      }
    }
    return keys;
  }

  private static String fullKey(String catalog, String key) {
    return "spark.sql.catalog." + catalog + "." + key;
  }

  /** Names the Connector, the options' names in order, and the timeouts, but no option's value. */
  @Override
  public String toString() {
    return "CatalogConfiguration{connector="
        + connector
        + ", options="
        + new TreeSet<>(options.keySet())
        + ", connectionTimeout="
        + connectionTimeout
        + ", metadataTimeout="
        + metadataTimeout
        + ", readTimeout="
        + readTimeout
        + "}";
  }
}
