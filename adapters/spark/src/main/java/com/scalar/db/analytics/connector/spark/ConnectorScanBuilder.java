package com.scalar.db.analytics.connector.spark;

import io.substrait.proto.Expression;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Builds the scan of one table: one complete request of its read, the filters Spark pushed into the
 * scan that Substrait expresses, and the columns the query needs ("Building offered plans" in the
 * adapter conventions).
 *
 * <p>Every filter is also returned to Spark, which applies it again after the scan. So the scan is
 * correct whichever conditions the adopted request applies, and {@link ConnectorScan} can fall back
 * to a request with fewer of them.
 */
final class ConnectorScanBuilder
    implements ScanBuilder, SupportsPushDownV2Filters, SupportsPushDownRequiredColumns {
  private final SparkConnectorCatalog catalog;
  private final String table;
  private final List<String> binding;
  private final List<BaseColumn> base;

  /** The base schema's columns that have a Spark type, by name. */
  private final Map<String, BaseColumn> columns = new LinkedHashMap<>();

  private final StructType schema;

  // What Spark pushed; each replaced whole, so that a callback that throws leaves them as they
  // were.
  private List<Predicate> offered = List.of();
  private List<Expression> conditions = List.of();
  private StructType required;

  ConnectorScanBuilder(
      SparkConnectorCatalog catalog,
      String table,
      List<String> binding,
      List<BaseColumn> base,
      StructType schema) {
    this.catalog = catalog;
    this.table = table;
    this.binding = binding;
    this.base = base;
    for (BaseColumn column : base) {
      if (column.sparkType.isPresent()) {
        columns.put(column.name, column);
      }
    }
    this.schema = schema;
    this.required = schema;
  }

  /**
   * Keeps the predicates that translate into conditions, and returns all of them, which Spark
   * applies after the scan.
   */
  @Override
  public Predicate[] pushPredicates(Predicate[] predicates) {
    List<Predicate> offered = new ArrayList<>();
    List<Expression> conditions = new Predicates(columns).translateAll(predicates, offered);
    this.offered = offered;
    this.conditions = conditions;
    return predicates;
  }

  /**
   * Returns the predicates the scan offers to the Connector. Spark asks before {@link #build()},
   * which may fall back to a request without them; the scan's description says which it adopted.
   */
  @Override
  public Predicate[] pushedPredicates() {
    return offered.toArray(new Predicate[0]);
  }

  /**
   * Keeps the top-level columns Spark needs, each with its whole type: the scan does not prune
   * fields inside a column.
   */
  @Override
  public void pruneColumns(StructType requiredSchema) {
    List<StructField> fields = new ArrayList<>();
    for (StructField field : requiredSchema.fields()) {
      fields.add(schema.apply(field.name()));
    }
    required = new StructType(fields.toArray(new StructField[0]));
  }

  /**
   * Returns the scan of the request: its columns and conditions. The scan plans it when Spark first
   * needs its batch or its description, not here: Spark also builds a scan only to ask for its
   * statistics, as {@code DESCRIBE TABLE EXTENDED} does, which needs no planning.
   */
  @Override
  public Scan build() {
    return new ConnectorScan(
        catalog,
        table,
        binding,
        base,
        required,
        schema,
        new ArrayList<>(columns.values()),
        conditions,
        offered);
  }
}
