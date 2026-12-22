package com.scalar.db.analytics.connector.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.types.CalendarIntervalType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import scala.jdk.javaapi.CollectionConverters;

/**
 * The adapter's scan of a query, and the rows its reader returns before Spark applies its filters
 * again: since every filter is returned to Spark, only the reader shows what the adopted result
 * did.
 */
final class ScanReads {
  private ScanReads() {}

  /** A query's rows, each as its values joined by {@code |}. */
  static List<String> rows(Dataset<Row> query) {
    return query.collectAsList().stream()
        .map(row -> row.mkString("|"))
        .collect(Collectors.toList());
  }

  /** The adapter's scan of a query, as Spark planned it. */
  static ConnectorScan scan(Dataset<Row> query) {
    SparkPlan plan = query.queryExecution().sparkPlan();
    for (SparkPlan leaf : CollectionConverters.asJava(plan.collectLeaves())) {
      if (leaf instanceof BatchScanExec) {
        return (ConnectorScan) ((BatchScanExec) leaf).scan();
      }
    }
    throw new AssertionError("no scan in " + plan);
  }

  /** The rows the scan's reader returns, as text. */
  static List<String> readerRows(ConnectorScan scan) throws Exception {
    Batch batch = scan.toBatch();
    InputPartition[] partitions = batch.planInputPartitions();
    assertEquals(1, partitions.length);
    return read(batch.createReaderFactory(), partitions[0], scan.readSchema());
  }

  /** The rows a reader of the factory returns for the partition, as text. */
  static List<String> read(
      PartitionReaderFactory factory, InputPartition partition, StructType schema)
      throws Exception {
    List<String> rows = new ArrayList<>();
    try (PartitionReader<ColumnarBatch> reader = factory.createColumnarReader(partition)) {
      while (reader.next()) {
        ColumnarBatch batch = reader.get();
        assertTrue(batch.numRows() > 0, "an empty batch");
        assertEquals(schema.size(), batch.numCols());
        for (int i = 0; i < batch.numRows(); i++) {
          InternalRow row = batch.getRow(i);
          List<String> values = new ArrayList<>();
          for (int j = 0; j < schema.size(); j++) {
            DataType type = schema.fields()[j].dataType();
            // ColumnarBatchRow.get reads no interval; getInterval does.
            Object value =
                row.isNullAt(j)
                    ? "null"
                    : type instanceof CalendarIntervalType ? row.getInterval(j) : row.get(j, type);
            values.add(String.valueOf(value));
          }
          rows.add(String.join("|", values));
        }
      }
    }
    return rows;
  }
}
