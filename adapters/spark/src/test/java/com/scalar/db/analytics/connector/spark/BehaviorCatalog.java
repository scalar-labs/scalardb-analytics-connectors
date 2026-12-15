package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.AnalyticsType;
import com.scalar.db.analytics.connector.MetadataValues;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * A catalog of the test Connector's read behaviors, which its table metadata cannot reach: a table
 * named {@code fail} or {@code block} makes the metadata request itself fail or block. Every
 * identifier is a table with the one column {@code value BIGINT} that the test Connector's reads
 * return, and its names are the read's binding, such as {@code batches.`3`} for three batches or
 * {@code x.fail} for a read that fails ({@code crates/connector-sdk/src/test_connector.rs}).
 *
 * <p>Its tables are the adapter's own: they plan and read through a {@link SparkConnectorCatalog}
 * with the same options, so only the table metadata is made up.
 */
public final class BehaviorCatalog implements TableCatalog {
  private SparkConnectorCatalog catalog;

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    catalog = new SparkConnectorCatalog();
    catalog.initialize(name, options);
  }

  @Override
  public String name() {
    return catalog.name();
  }

  @Override
  public Table loadTable(Identifier identifier) {
    List<String> names = new ArrayList<>(Arrays.asList(identifier.namespace()));
    names.add(identifier.name());
    return new ConnectorTable(
        catalog,
        catalog.name() + "." + SparkConnectorCatalog.quote(names),
        MetadataValues.table(names, MetadataValues.column("value", 1, AnalyticsType.BIG_INT)));
  }

  @Override
  public Identifier[] listTables(String[] namespace) {
    return new Identifier[0];
  }

  @Override
  @SuppressWarnings("deprecation")
  public Table createTable(
      Identifier identifier,
      Column[] columns,
      Transform[] partitions,
      Map<String, String> properties) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Table alterTable(Identifier identifier, TableChange... changes) {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean dropTable(Identifier identifier) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void renameTable(Identifier oldIdentifier, Identifier newIdentifier) {
    throw new UnsupportedOperationException();
  }
}
