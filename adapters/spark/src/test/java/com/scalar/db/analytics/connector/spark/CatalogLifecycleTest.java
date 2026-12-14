package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.ErrorKind;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A catalog opens its Data Source when Spark initializes it and closes it when the application
 * ends; an initialization that fails leaves nothing behind.
 */
class CatalogLifecycleTest {
  private static List<String> rows(LocalSpark spark, String sql) {
    return spark.session.sql(sql).collectAsList().stream()
        .map(row -> row.mkString("|"))
        .collect(Collectors.toList());
  }

  @Test
  void theDataSourceClosesWhenTheApplicationEnds(@TempDir Path directory) throws Exception {
    SparkConnectorCatalog catalog;
    try (LocalSpark spark =
        LocalSpark.start(
            directory.resolve("first"),
            TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-lifecycle")))) {
      assertEquals(List.of("test"), rows(spark, "SHOW NAMESPACES IN cat"));
      catalog = TestCatalogs.open("direct", TestCatalogs.options("spark-lifecycle"));
      assertArrayEquals(new String[][] {{"test"}}, catalog.listNamespaces());
    }
    // Stopping Spark ended the application, which closed the catalog.
    IllegalStateException closed =
        assertThrows(IllegalStateException.class, catalog::listNamespaces);
    assertEquals("the catalog is closed", closed.getMessage());
    assertThrows(
        IllegalStateException.class,
        () -> catalog.loadTable(Identifier.of(new String[] {"test", "public"}, "orders")));

    // A later application in the same JVM gets catalogs of its own, on the library the first
    // initialized.
    try (LocalSpark spark =
        LocalSpark.start(
            directory.resolve("second"),
            TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-lifecycle")))) {
      assertEquals(
          List.of("test.public", "test.sales"), rows(spark, "SHOW NAMESPACES IN cat.test"));
    }
  }

  @Test
  void aFailedInitializationIsTriedAgainOnTheNextUse(@TempDir Path directory) {
    try (LocalSpark spark =
        LocalSpark.start(
            directory, TestCatalogs.sparkConf("bad", TestCatalogs.options("fail-open")))) {
      for (int attempt = 0; attempt < 2; attempt++) {
        Throwable error =
            assertThrows(Throwable.class, () -> rows(spark, "SHOW NAMESPACES IN bad"));
        while (!(error instanceof SparkConnectorException) && error.getCause() != null) {
          error = error.getCause();
        }
        assertTrue(error instanceof SparkConnectorException, error.toString());
        assertEquals(ErrorKind.DATA_SOURCE, ((ConnectorException) error.getCause()).kind());
      }
      // Spark reads the catalog's options again: with a label that opens, the catalog works.
      spark.session.sql("SET spark.sql.catalog.bad.option.label=spark-lifecycle");
      assertEquals(List.of("test"), rows(spark, "SHOW NAMESPACES IN bad"));
    }
  }
}
