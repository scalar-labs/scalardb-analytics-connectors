package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ConnectorExceptionTest {
  @Test
  void everyKindHasTheValueOfTheCHeader() throws IOException {
    String header =
        new String(
            Files.readAllBytes(Paths.get(System.getProperty("connector.header"))),
            StandardCharsets.UTF_8);
    long declared =
        header.lines().filter(line -> line.contains("SCALARDB_ANALYTICS_CONNECTOR_ERROR_KIND_"))
            .count();
    assertEquals(declared, ErrorKind.values().length);
    for (ErrorKind kind : ErrorKind.values()) {
      String declaration =
          "SCALARDB_ANALYTICS_CONNECTOR_ERROR_KIND_" + kind.name() + " = " + kind.code + ",";
      assertTrue(header.contains(declaration), declaration);
      assertEquals(kind, ErrorKind.ofCode(kind.code));
    }
  }

  @Test
  void theDataSourceMessageStaysOutOfTheMessage() {
    ConnectorException error =
        new ConnectorException(
            ErrorKind.DATA_SOURCE.code, true, "the query failed", "40001", "row 'secret' conflicts");
    assertEquals(ErrorKind.DATA_SOURCE, error.kind());
    assertTrue(error.isRetryable());
    assertEquals("the query failed", error.getMessage());
    assertEquals(Optional.of("40001"), error.dataSourceCode());
    assertEquals(Optional.of("row 'secret' conflicts"), error.dataSourceMessage());
    assertEquals(
        "com.scalar.db.analytics.connector.ConnectorException (DATA_SOURCE, retryable):"
            + " the query failed",
        error.toString());
    assertFalse(error.toString().contains("secret"));
  }
}
