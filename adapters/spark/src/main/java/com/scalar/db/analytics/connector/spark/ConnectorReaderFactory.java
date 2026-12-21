package com.scalar.db.analytics.connector.spark;

import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;

/**
 * What a scan's executors need besides the partition: the Data Source's connection settings, which
 * they open it with ("Connection settings and credentials" in the connector contract: the driver
 * sends them rather than executors reading Spark's configuration, which may not hold them), and the
 * planned stream schema with Spark's columns of it.
 *
 * <p>Spark serializes it into every task of the scan. The connection options may hold credentials,
 * so Spark's RPC encryption should be on; this class prints none of them.
 */
final class ConnectorReaderFactory implements PartitionReaderFactory {
  private static final long serialVersionUID = 1L;

  final String catalog;
  final String table;
  final CatalogConfiguration configuration;

  /** Each stream column as {@link ArrowColumns#describe} describes its planned Arrow field. */
  final List<String> streamColumns;

  final StructType readSchema;

  /** The stream column of each column of the read schema. */
  final int[] streamColumnOfRead;

  ConnectorReaderFactory(
      String catalog,
      String table,
      CatalogConfiguration configuration,
      List<BaseColumn> stream,
      StructType readSchema) {
    this.catalog = catalog;
    this.table = table;
    this.configuration = configuration;
    List<String> streamColumns = new ArrayList<>();
    List<String> names = new ArrayList<>();
    for (BaseColumn column : stream) {
      streamColumns.add(
          ArrowColumns.describe(ArrowColumns.field(column.name, column.type, column.nullable)));
      names.add(column.name);
    }
    this.streamColumns = streamColumns;
    this.readSchema = readSchema;
    this.streamColumnOfRead = new int[readSchema.size()];
    for (int i = 0; i < streamColumnOfRead.length; i++) {
      streamColumnOfRead[i] = names.indexOf(readSchema.fields()[i].name());
    }
  }

  /** Reads are columnar only. */
  @Override
  public PartitionReader<InternalRow> createReader(InputPartition partition) {
    throw new UnsupportedOperationException("ScalarDB Analytics reads are columnar");
  }

  @Override
  public boolean supportColumnarReads(InputPartition partition) {
    return true;
  }

  @Override
  public PartitionReader<ColumnarBatch> createColumnarReader(InputPartition partition) {
    return new ConnectorPartitionReader(
        this, ((ConnectorScan.RemoteReadPartition) partition).remoteExecution);
  }

  /** Names the table, without the connection settings. */
  @Override
  public String toString() {
    return "ConnectorReaderFactory{" + table + "}";
  }
}
