package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.MetadataValues.namespace;
import static com.scalar.db.analytics.connector.MetadataValues.unreadableNamespaces;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.junit.jupiter.api.Test;

/**
 * The namespace list as Spark sees it, for shapes the test Connector's catalog lacks: a namespace
 * that exists only because an unreadable range lies inside it.
 */
class NamespacesTest {
  private static final SparkConnectorCatalog CATALOG = new SparkConnectorCatalog();

  @Test
  void aNamespaceHoldingOnlyAnUnreadableRangeExists() throws Exception {
    SparkConnectorCatalog.Namespaces namespaces =
        new SparkConnectorCatalog.Namespaces(
            List.of(namespace("a", "b"), unreadableNamespaces("c", "d", "e")));

    // [c] and [c, d] hold the range, which the source reported inside them.
    for (List<String> path : List.of(List.of("c"), List.of("c", "d"))) {
      assertTrue(namespaces.exists(path), path.toString());
      namespaces.check(path, CATALOG);
    }
    assertEquals(Set.of(List.of("a"), List.of("c")), namespaces.children(List.of()));
    assertEquals(Set.of(List.of("c", "d")), namespaces.children(List.of("c")));
    // The range itself is not listed.
    assertEquals(Set.of(), namespaces.children(List.of("c", "d")));

    // The range, and anything in it, may or may not exist.
    for (List<String> path : List.of(List.of("c", "d", "e"), List.of("c", "d", "e", "f"))) {
      assertFalse(namespaces.exists(path), path.toString());
      assertThrows(SparkConnectorException.class, () -> namespaces.check(path, CATALOG));
    }
    // Outside the range, a namespace not listed is missing.
    assertThrows(NoSuchNamespaceException.class, () -> namespaces.check(List.of("c", "x"), CATALOG));
    assertThrows(NoSuchNamespaceException.class, () -> namespaces.check(List.of("z"), CATALOG));
  }
}
