package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.AnalyticsType;
import com.scalar.db.analytics.connector.Column;
import com.scalar.db.analytics.connector.ColumnType;
import com.scalar.db.analytics.connector.TableMetadata;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.spark.sql.types.DataType;

/**
 * A column of a table's base schema: a column of its table metadata with an Analytics type, at its
 * position among them ("Building offered plans" in the adapter conventions). Unsupported columns
 * and columns whose type was not read are not part of it.
 */
final class BaseColumn {
  final String name;

  /** The position in the base schema, which the offered plan's column references use. */
  final int position;

  final AnalyticsType type;
  final boolean nullable;

  /** The column's Spark type; absent for an Analytics type Spark has none for. */
  final Optional<DataType> sparkType;

  private BaseColumn(String name, int position, AnalyticsType type, boolean nullable) {
    this.name = name;
    this.position = position;
    this.type = type;
    this.nullable = nullable;
    this.sparkType = SparkTypes.of(type);
  }

  /** The same column under another name, as a plan's root may name it. */
  BaseColumn named(String name) {
    return name.equals(this.name) ? this : new BaseColumn(name, position, type, nullable);
  }

  /** The base schema of a table, in ordinal order. */
  static List<BaseColumn> of(TableMetadata metadata) {
    List<BaseColumn> columns = new ArrayList<>();
    // The binding returns the columns in ordinal order.
    for (Column column : metadata.columns()) {
      if (column.type().kind() == ColumnType.Kind.MAPPED) {
        columns.add(
            new BaseColumn(
                column.name(),
                columns.size(),
                ((ColumnType.Mapped) column.type()).analyticsType(),
                column.isNullable()));
      }
    }
    return columns;
  }
}
