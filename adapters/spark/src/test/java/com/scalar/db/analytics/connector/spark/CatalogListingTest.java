package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Namespaces and tables of the test Connector, listed through the catalog's methods and through
 * Spark SQL: namespaces {@code [test, public]} and {@code [test, sales]}, the unreadable range
 * {@code [test, restricted]}, and the tables {@code orders}, {@code order_view}, and {@code
 * events}.
 */
class CatalogListingTest {
  @TempDir static Path directory;

  private static LocalSpark spark;
  private static SparkConnectorCatalog catalog;

  @BeforeAll
  static void start() {
    spark =
        LocalSpark.start(
            directory, TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-listing")));
    catalog = TestCatalogs.open("direct", TestCatalogs.options("spark-listing"));
  }

  @AfterAll
  static void stop() {
    spark.close();
  }

  private static List<String> rows(String sql) {
    return spark.session.sql(sql).collectAsList().stream()
        .map(row -> row.mkString("|"))
        .collect(Collectors.toList());
  }

  private static List<List<String>> paths(String[][] namespaces) {
    return Arrays.stream(namespaces).map(List::of).collect(Collectors.toList());
  }

  private static String[] path(String... names) {
    return names;
  }

  @Test
  void theRootListsTheFirstNamesAndEachNamespaceItsChildren() throws Exception {
    assertEquals(List.of(List.of("test")), paths(catalog.listNamespaces()));
    // The unreadable range [test, restricted] is not listed.
    assertEquals(
        List.of(List.of("test", "public"), List.of("test", "sales")),
        paths(catalog.listNamespaces(path("test"))));
    assertEquals(List.of(), paths(catalog.listNamespaces(path("test", "public"))));
    assertEquals(List.of(List.of("test")), paths(catalog.listNamespaces(path())));

    assertEquals(List.of("test"), rows("SHOW NAMESPACES IN cat"));
    assertEquals(List.of("test.public", "test.sales"), rows("SHOW NAMESPACES IN cat.test"));
  }

  @Test
  void aNamespaceExistsWhenListedOrHoldingOneThatIs() throws Exception {
    assertTrue(catalog.namespaceExists(path("test")));
    assertTrue(catalog.namespaceExists(path("test", "public")));
    assertTrue(catalog.namespaceExists(path()));
    assertFalse(catalog.namespaceExists(path("public")));
    assertFalse(catalog.namespaceExists(path("test", "public", "orders")));
    assertFalse(catalog.namespaceExists(path("TEST")));
    assertEquals(java.util.Map.of(), catalog.loadNamespaceMetadata(path("test", "sales")));

    assertThrows(NoSuchNamespaceException.class, () -> catalog.listNamespaces(path("nowhere")));
    assertThrows(
        NoSuchNamespaceException.class, () -> catalog.loadNamespaceMetadata(path("nowhere")));
    AnalysisException missing =
        assertThrows(AnalysisException.class, () -> rows("SHOW NAMESPACES IN cat.nowhere"));
    assertEquals("SCHEMA_NOT_FOUND", missing.getCondition());
  }

  @Test
  void aNamespaceInAnUnreadableRangeFailsRatherThanBeingMissing() {
    // The range does not mean that it is empty or absent.
    for (String[] namespace :
        new String[][] {path("test", "restricted"), path("test", "restricted", "inner")}) {
      SparkConnectorException error =
          assertThrows(
              SparkConnectorException.class, () -> catalog.namespaceExists(namespace));
      assertEquals(
          "ScalarDB Analytics could not read namespace "
              + String.join(".", namespace)
              + " in catalog direct",
          error.getMessage());
      assertThrows(SparkConnectorException.class, () -> catalog.listNamespaces(namespace));
    }
  }

  @Test
  void tablesAreListedForExactlyTheirNamespace() throws Exception {
    assertArrayEquals(
        new Identifier[] {
          Identifier.of(path("test", "public"), "orders"),
          Identifier.of(path("test", "public"), "order_view")
        },
        catalog.listTables(path("test", "public")));
    assertArrayEquals(
        new Identifier[] {Identifier.of(path("test", "sales"), "events")},
        catalog.listTables(path("test", "sales")));
    // A namespace that holds namespaces but no table, and the root.
    assertArrayEquals(new Identifier[0], catalog.listTables(path("test")));
    assertArrayEquals(new Identifier[0], catalog.listTables(path()));

    assertEquals(
        List.of("test.public|orders|false", "test.public|order_view|false"),
        rows("SHOW TABLES IN cat.test.public"));
    assertEquals(List.of(), rows("SHOW TABLES IN cat.test"));
  }

  @Test
  void tablesOfAMissingOrUnreadableNamespaceFail() {
    assertThrows(NoSuchNamespaceException.class, () -> catalog.listTables(path("nowhere")));
    // The namespace filter matches the last name, public, but the namespace is not [test, public].
    assertThrows(
        NoSuchNamespaceException.class, () -> catalog.listTables(path("other", "public")));
    AnalysisException missing =
        assertThrows(AnalysisException.class, () -> rows("SHOW TABLES IN cat.nowhere"));
    assertEquals("SCHEMA_NOT_FOUND", missing.getCondition());

    SparkConnectorException unreadable =
        assertThrows(
            SparkConnectorException.class, () -> catalog.listTables(path("test", "restricted")));
    assertEquals(
        "ScalarDB Analytics could not read the tables of namespace test.restricted in catalog"
            + " direct",
        unreadable.getMessage());
  }

  @Test
  void namesAreQuotedAsSparkQuotesThem() {
    assertEquals("test.public", SparkConnectorCatalog.quote(List.of("test", "public")));
    assertEquals(
        "`a.b`.`c d`.`x``y`.`1`.``.t_1",
        SparkConnectorCatalog.quote(List.of("a.b", "c d", "x`y", "1", "", "t_1")));
  }
}
