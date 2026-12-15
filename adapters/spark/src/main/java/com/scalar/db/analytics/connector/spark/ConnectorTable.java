package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.Column;
import com.scalar.db.analytics.connector.ColumnType;
import com.scalar.db.analytics.connector.TableMetadata;
import com.scalar.db.analytics.connector.TableRecord;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * A table of a Data Source, with the schema its table metadata gives it.
 *
 * <p>The schema holds the columns that have a Spark type, in ordinal order, with their
 * nullability. A column without one is left out, because it never reaches a read ("Unsupported
 * columns" in the Analytics types): an unsupported column, a column whose type was not read, or an
 * Analytics type that has no Spark type. The property {@value #OMITTED_COLUMNS} names them.
 *
 * <p>The table can be read ({@link ConnectorScanBuilder}), not written: Spark refuses writes
 * while analyzing the query.
 */
final class ConnectorTable implements SupportsRead {
  /** The property naming the source's kind of the table: TABLE, VIEW, EXTERNAL, or its own term. */
  static final String TABLE_KIND = "scalardb.analytics.table_kind";

  /**
   * The property saying whether the table metadata is complete. An incomplete table has an item
   * that could not be read, such as a column's type, or may lack columns the credential may not
   * read ("Missing information" in the connector contract).
   */
  static final String COMPLETE = "scalardb.analytics.complete";

  /** The property naming the columns left out of the schema and why, when there are any. */
  static final String OMITTED_COLUMNS = "scalardb.analytics.omitted_columns";

  private final SparkConnectorCatalog catalog;
  private final String name;
  private final TableMetadata metadata;
  private final List<BaseColumn> base;
  private final StructType schema;
  private final Map<String, String> properties;

  /**
   * @param catalog the catalog that reads the table
   * @param name the table's name in Spark, with its catalog
   * @param record a table that was read, completely or not
   */
  ConnectorTable(SparkConnectorCatalog catalog, String name, TableRecord.Read record) {
    this.catalog = catalog;
    this.name = name;
    this.metadata = record.tableMetadata();
    this.base = BaseColumn.of(metadata);
    List<StructField> fields = new ArrayList<>();
    for (BaseColumn column : base) {
      column.sparkType.ifPresent(
          type -> fields.add(DataTypes.createStructField(column.name, type, column.nullable)));
    }
    List<String> omitted = new ArrayList<>();
    // The binding returns the columns in ordinal order.
    for (Column column : metadata.columns()) {
      if (sparkType(column.type()).isEmpty()) {
        omitted.add(column.name() + " (" + whyOmitted(column.type()) + ")");
      }
    }
    this.schema = DataTypes.createStructType(fields);
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put(TABLE_KIND, metadata.otherKind().orElse(metadata.tableKind().name()));
    properties.put(COMPLETE, Boolean.toString(record.isComplete()));
    if (!omitted.isEmpty()) {
      properties.put(OMITTED_COLUMNS, String.join(", ", omitted));
    }
    this.properties = Collections.unmodifiableMap(properties);
  }

  private static Optional<DataType> sparkType(ColumnType type) {
    return type.kind() == ColumnType.Kind.MAPPED
        ? SparkTypes.of(((ColumnType.Mapped) type).analyticsType())
        : Optional.empty();
  }

  /**
   * Says why a column has no Spark type, with its Data Source type when it was read, as the DuckDB
   * adapter's table comment does. The reason of a type that was not read may carry text from the
   * Data Source, so it is left out.
   */
  private static String whyOmitted(ColumnType type) {
    switch (type.kind()) {
      case MAPPED:
        return ((ColumnType.Mapped) type).analyticsType() + " has no Spark type";
      case UNSUPPORTED:
        {
          ColumnType.Unsupported unsupported = (ColumnType.Unsupported) type;
          switch (unsupported.reason()) {
            case NOT_MAPPED:
              return unsupported.dataSourceType() + " has no Analytics type";
            case MAPPING_NOT_IMPLEMENTED:
              return unsupported.dataSourceType() + " is not mapped yet";
            case PARAMETER_OUT_OF_RANGE:
              return unsupported.dataSourceType() + " has parameters outside the Analytics type";
          }
          return unsupported.dataSourceType() + " is unsupported";
        }
      case UNREAD:
        return "type not read";
    }
    throw new IllegalArgumentException("unknown column type kind " + type.kind());
  }

  @Override
  public String name() {
    return name;
  }

  /**
   * Spark 4.0 requires this method, though it deprecates it for {@code columns()}, which it derives
   * from it by default.
   */
  @Override
  @SuppressWarnings("deprecation")
  public StructType schema() {
    return schema;
  }

  @Override
  public Map<String, String> properties() {
    return properties;
  }

  /** Batch reads only, so that Spark refuses writes and streams. */
  @Override
  public Set<TableCapability> capabilities() {
    return Collections.singleton(TableCapability.BATCH_READ);
  }

  /** Starts a scan; Spark's options for it, such as {@code DataFrameReader}'s, are unused. */
  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    return new ConnectorScanBuilder(catalog, name, metadata.table(), base, schema);
  }

  @Override
  public String toString() {
    return name;
  }
}
