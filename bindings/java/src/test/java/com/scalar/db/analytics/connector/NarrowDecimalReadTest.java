package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Reads decimal columns of the test Connector, through Arrow Java's C Data interface as the README
 * describes, in a JVM of its own. The library sends a decimal of precision up to 9 as Decimal32 and
 * up to 18 as Decimal64. Arrow Java, up to at least 20.0.0, imports both into its 128-bit {@link
 * DecimalVector} over their 4- or 8-byte values, so the vector's accessors return wrong values
 * without an error, while the values read from the data buffer at their own width are right. If a
 * later Arrow Java reads them correctly, {@link #arrowJavaMisreadsNarrowDecimals} fails, and the
 * README's guidance is due for an update.
 */
class NarrowDecimalReadTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));
  private static final BufferAllocator ALLOCATOR = new RootAllocator();
  /** What the test Connector's {@code decimals} read returns in each column, at scale 2. */
  private static final List<BigDecimal> EXPECTED =
      Arrays.asList(new BigDecimal("10.50"), new BigDecimal("-10.50"), null);

  private static DataSource dataSource;

  @BeforeAll
  static void open() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    dataSource = LIBRARY.openDataSource("test", Map.of("label", "java-decimals"));
  }

  @AfterAll
  static void close() {
    dataSource.close();
    ALLOCATOR.close();
  }

  /** A column's Arrow decimal type, and its values as the vector and its data buffer give them. */
  private static final class DecimalColumn {
    final ArrowType.Decimal type;
    final List<BigDecimal> accessed = new ArrayList<>();
    final List<BigDecimal> atWidth = new ArrayList<>();

    DecimalColumn(DecimalVector vector) {
      type = (ArrowType.Decimal) vector.getField().getType();
      int bytes = type.getBitWidth() / 8;
      for (int i = 0; i < vector.getValueCount(); i++) {
        accessed.add(vector.getObject(i));
        atWidth.add(vector.isNull(i) ? null : atWidth(vector, i, bytes));
      }
    }

    /** The value at a position, read from the data buffer at the type's own width. */
    private static BigDecimal atWidth(DecimalVector vector, int index, int bytes) {
      long offset = (long) index * bytes;
      switch (bytes) {
        case 4:
          return BigDecimal.valueOf(vector.getDataBuffer().getInt(offset), vector.getScale());
        case 8:
          return BigDecimal.valueOf(vector.getDataBuffer().getLong(offset), vector.getScale());
        default:
          return vector.getObject(index);
      }
    }
  }

  /** Reads the columns, each of a precision and scale 2, and returns them by name. */
  private static Map<String, DecimalColumn> read(Map<String, Integer> precisions) throws Exception {
    Map<String, DecimalColumn> columns = new LinkedHashMap<>();
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution =
            ((PushdownResult.Planned) session.planPushdown(OfferedPlans.readDecimals(precisions)))
                .remoteExecution();
        ArrowArrayStream stream = ArrowArrayStream.allocateNew(ALLOCATOR);
        Operation operation =
            session.startRead(remoteExecution, Duration.ofSeconds(60), stream.memoryAddress());
        ArrowReader reader = Data.importArrayStream(ALLOCATOR, stream)) {
      assertTrue(reader.loadNextBatch());
      VectorSchemaRoot root = reader.getVectorSchemaRoot();
      for (String name : precisions.keySet()) {
        // Arrow Java has no narrower decimal vector.
        columns.put(name, new DecimalColumn((DecimalVector) root.getVector(name)));
      }
      assertFalse(reader.loadNextBatch());
      assertFalse(operation.error().isPresent());
    }
    return columns;
  }

  private static Map<String, Integer> precisions() {
    Map<String, Integer> precisions = new LinkedHashMap<>();
    precisions.put("d32", 9);
    precisions.put("dec", 10);
    precisions.put("d128", 38);
    return precisions;
  }

  @Test
  void eachDecimalArrivesInTheNarrowestArrowWidthOfItsPrecision() throws Exception {
    Map<String, DecimalColumn> columns = read(precisions());
    assertEquals(new ArrowType.Decimal(9, 2, 32), columns.get("d32").type);
    assertEquals(new ArrowType.Decimal(10, 2, 64), columns.get("dec").type);
    assertEquals(new ArrowType.Decimal(38, 2, 128), columns.get("d128").type);
  }

  @Test
  void decimal128IsReadCorrectlyThroughItsVector() throws Exception {
    assertEquals(EXPECTED, read(precisions()).get("d128").accessed);
  }

  @Test
  void narrowDecimalsAreReadCorrectlyAtTheirOwnWidth() throws Exception {
    Map<String, DecimalColumn> columns = read(precisions());
    assertEquals(EXPECTED, columns.get("d32").atWidth);
    assertEquals(EXPECTED, columns.get("dec").atWidth);
  }

  @Test
  void arrowJavaMisreadsNarrowDecimals() throws Exception {
    Map<String, DecimalColumn> columns = read(precisions());
    // The vector reads 16 bytes per value: the first value of the Decimal64
    // column is its two values as one 128-bit integer, 1050 + -1050 * 2^64.
    assertEquals(
        new BigDecimal("-193690812773950291957.50"), columns.get("dec").accessed.get(0));
    // The Decimal32 column's first value takes in bytes past its three values.
    assertNotEquals(EXPECTED.get(0), columns.get("d32").accessed.get(0));
    for (String name : List.of("d32", "dec")) {
      assertNotEquals(EXPECTED.get(1), columns.get(name).accessed.get(1), name);
      // Validity is a bitmap of its own, so nulls are still right.
      assertNull(columns.get(name).accessed.get(2), name);
    }
  }
}
