package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Connection option values, which may be credentials, appear in no message, {@code toString} or
 * stack trace of the binding, in a JVM of its own.
 */
class SecretOptionTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  private static final String SECRET = "s3cr3t-hunter2";

  @BeforeAll
  static void initialize() {
    LIBRARY.initialize(LibrarySettings.builder().build());
  }

  private static Map<String, String> options(String... pairs) {
    Map<String, String> options = new HashMap<>();
    for (int i = 0; i < pairs.length; i += 2) {
      options.put(pairs[i], pairs[i + 1]);
    }
    return options;
  }

  @Test
  void anOpenedDataSourceAndItsSessionsShowNoOptionValue() {
    try (DataSource dataSource =
            LIBRARY.openDataSource("test", options("label", "java-secret", "token", SECRET));
        Session session = dataSource.openSession()) {
      assertHidden(dataSource.toString());
      assertHidden(session.toString());
    }
  }

  @Test
  void noErrorShowsAnOptionValue() {
    // Each fails with the secret among the options, and in a non-secret option too.
    assertFailsHidden("test", options("token", SECRET));
    assertFailsHidden("test", options("label", "java-secret", "token", SECRET, "attempts", "x"));
    assertFailsHidden("test", options("label", "java-secret", "attempts", SECRET));
    assertFailsHidden("test", options("label", "java-secret", "verbose", SECRET));
    assertFailsHidden("test", options("label", "java-secret", "password", SECRET));
    assertFailsHidden("test", options("label", "java-secret", "token", SECRET + "\0"));
    assertFailsHidden("test", options("label", "java-secret", "token", SECRET + "\uDC00"));
    assertFailsHidden("test", options("label", "fail-open", "token", SECRET));
    assertFailsHidden("nope", options("label", "java-secret", "token", SECRET));
    Map<String, String> nullValue = options("label", SECRET);
    nullValue.put("token", null);
    assertFailsHidden("test", nullValue);
  }

  private static void assertFailsHidden(String connector, Map<String, String> options) {
    Executable open = () -> LIBRARY.openDataSource(connector, options);
    Throwable error = assertThrows(RuntimeException.class, open);
    assertTrue(
        error instanceof ConnectorException || error instanceof NullPointerException,
        error.toString());
    assertHidden(String.valueOf(error.getMessage()));
    assertHidden(error.toString());
    StringWriter trace = new StringWriter();
    error.printStackTrace(new PrintWriter(trace));
    assertHidden(trace.toString());
  }

  private static void assertHidden(String text) {
    assertFalse(text.contains(SECRET), text);
  }
}
