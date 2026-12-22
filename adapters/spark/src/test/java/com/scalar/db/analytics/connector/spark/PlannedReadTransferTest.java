package com.scalar.db.analytics.connector.spark;

import static com.scalar.db.analytics.connector.spark.ScanReads.read;
import static com.scalar.db.analytics.connector.spark.ScanReads.rows;
import static com.scalar.db.analytics.connector.spark.ScanReads.scan;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.file.Path;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * What the driver hands an executor ("Execution in another process" in the adapter conventions):
 * the partition and the reader factory, which Spark serializes into each task, hold no native
 * handle. Read after the driver's application has ended, which closed its catalog and Data Source,
 * they still read the adopted result, in a JVM of its own. The end-to-end test reads with an
 * executor in a JVM of its own as well.
 */
class PlannedReadTransferTest {
  private static byte[] serialize(Object value) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(value);
    }
    return bytes.toByteArray();
  }

  private static Object deserialize(byte[] bytes) throws Exception {
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
      return in.readObject();
    }
  }

  @Test
  void aPlannedReadIsReadAfterTheDriversCatalogClosed(@TempDir Path directory) throws Exception {
    byte[] partition;
    byte[] factory;
    StructType schema;
    List<String> expected;
    SparkConnectorCatalog catalog;
    try (LocalSpark spark =
        LocalSpark.start(
            directory, TestCatalogs.sparkConf("cat", TestCatalogs.options("spark-transfer")))) {
      Dataset<Row> query =
          spark.session.sql(
              "SELECT txt, i32 FROM cat.test.public.remote_values WHERE f64 > 2.0D");
      expected = rows(query);
      ConnectorScan scan = scan(query);
      Batch batch = scan.toBatch();
      partition = serialize(batch.planInputPartitions()[0]);
      factory = serialize(batch.createReaderFactory());
      schema = scan.readSchema();
      catalog =
          (SparkConnectorCatalog) spark.session.sessionState().catalogManager().catalog("cat");
    }
    assertEquals(List.of("text|42"), expected);
    // Ending the application closed the driver's catalog and its Data Source.
    assertThrows(IllegalStateException.class, catalog::listNamespaces);
    // The reader opens a Data Source of its own and restores the remote execution: the local
    // filter keeps the row of values, in the scan's columns (the table's order).
    assertEquals(
        List.of("42|2.5|text"),
        read(
            (PartitionReaderFactory) deserialize(factory),
            (InputPartition) deserialize(partition),
            schema));
  }
}
