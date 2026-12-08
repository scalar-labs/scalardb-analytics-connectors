package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Paths;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** The library's static information, before initialization, in a JVM of its own. */
class StaticInformationTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  @Test
  void theStaticInformationIsAvailableBeforeInitialization() {
    assertFalse(LIBRARY.isInitialized());
    String document = LIBRARY.staticInformation();
    assertTrue(document.startsWith("{"), document);
    assertTrue(document.contains("\"static_information_version\":1"), document);
    assertTrue(document.matches("(?s).*\"library_version\":\"[^\"]+\".*"), document);
    assertTrue(document.contains("\"name\":\"test\""), document);
    // The test Connector's token option is marked as a secret, which callers hide.
    assertEquals("true", optionField(document, "token", "secret"));
    assertEquals("false", optionField(document, "label", "secret"));
    assertEquals(document, LIBRARY.staticInformation());
  }

  @Test
  void openingADataSourceBeforeInitializationIsAnInvalidState() {
    ConnectorException error =
        assertThrows(
            ConnectorException.class,
            () -> LIBRARY.openDataSource("test", Map.of("label", "java-early")));
    assertEquals(ErrorKind.INVALID_STATE, error.kind());
    assertEquals("the library is not initialized", error.getMessage());
  }

  /** Returns a scalar field of the option object with this key. */
  private static String optionField(String document, String key, String field) {
    Matcher option =
        Pattern.compile("\\{[^{}]*\"key\":\"" + Pattern.quote(key) + "\"[^{}]*\\}")
            .matcher(document);
    assertTrue(option.find(), key);
    Matcher value =
        Pattern.compile("\"" + Pattern.quote(field) + "\":([^,}]+)").matcher(option.group());
    assertTrue(value.find(), field);
    return value.group(1);
  }
}
