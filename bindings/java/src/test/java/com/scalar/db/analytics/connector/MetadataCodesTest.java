package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.ToIntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * The metadata enumerations carry the C header's values, and the factories the JNI library calls
 * convert every value, including those the test Connector never returns, and reject a value outside
 * the header's constants. No library is loaded.
 */
class MetadataCodesTest {
  @Test
  void everyEnumerationHasTheValuesOfTheCHeader() throws IOException {
    String header =
        new String(
            Files.readAllBytes(Paths.get(System.getProperty("connector.header"))),
            StandardCharsets.UTF_8);
    assertCodes(header, "TableKind", TableKind.values(), value -> value.code);
    assertCodes(header, "UnsupportedReason", UnsupportedReason.values(), value -> value.code);
    assertCodes(header, "UniqueKind", UniqueKind.values(), value -> value.code);
    assertCodes(header, "ReportedState", Reported.Kind.values(), value -> value.code);
    assertCodes(header, "ListedState", NamespaceEntry.Kind.values(), value -> value.code);
    assertCodes(header, "ListedState", TableEntry.Kind.values(), value -> value.code);
    assertCodes(header, "TableRecordState", TableRecord.Kind.values(), value -> value.code);
    assertCodes(header, "ColumnTypeState", ColumnType.Kind.values(), value -> value.code);
    assertCodes(header, "AnalyticsTypeKind", AnalyticsType.Kind.values(), value -> value.code);
    assertCodes(header, "ConstraintKind", Constraint.Kind.values(), value -> value.code);
  }

  /** The constants named {@code ScalardbAnalyticsConnector<type>_<NAME>} are exactly these. */
  private static <E extends Enum<E>> void assertCodes(
      String header, String type, E[] values, ToIntFunction<E> code) {
    Map<String, Integer> declared = new TreeMap<>();
    Matcher matcher =
        Pattern.compile("#define ScalardbAnalyticsConnector" + type + "_(\\w+) (\\d+)")
            .matcher(header);
    while (matcher.find()) {
      declared.put(matcher.group(1), Integer.parseInt(matcher.group(2)));
    }
    Map<String, Integer> java = new TreeMap<>();
    for (E value : values) {
      java.put(value.name(), code.applyAsInt(value));
    }
    assertEquals(declared, java, type);
  }

  @Test
  void theFactoriesConvertValuesTheTestConnectorNeverReturns() {
    TableEntry external = NativeMetadata.tableItem(new String[] {"s", "t"}, 3, "ignored");
    assertEquals(
        new TableEntry.Item(List.of("s", "t"), TableKind.EXTERNAL, null), external);

    assertEquals(
        new ColumnType.Unsupported("money", UnsupportedReason.MAPPING_NOT_IMPLEMENTED),
        NativeMetadata.unsupportedType("money", 2));
    assertEquals(
        new ColumnType.Unsupported("numeric(99)", UnsupportedReason.PARAMETER_OUT_OF_RANGE),
        NativeMetadata.unsupportedType("numeric(99)", 3));

    Constraint.Unique unique =
        (Constraint.Unique) NativeMetadata.unique("k", true, new String[] {"a", "b"}, 1, null);
    assertEquals(UniqueKind.CONSTRAINT, unique.uniqueKind());
    assertEquals(Optional.empty(), unique.condition());
    assertEquals("UNIQUE k CONSTRAINT [a, b]", unique.toString());

    TableMetadataResult result =
        NativeMetadata.tableMetadataResult(
            new TableRecord[0], "postgresql", "0.1.0", "adbc_driver_postgresql", "1.8.0", "0.1.0");
    assertEquals(
        Optional.of(new Component("adbc_driver_postgresql", "1.8.0")),
        result.retrieval().adbcDriver());

    AnalyticsType nested =
        NativeMetadata.arrayType(
            NativeMetadata.mapType(AnalyticsType.TEXT, AnalyticsType.INT, false), false);
    assertEquals("ARRAY<MAP<TEXT, INT NOT NULL> NOT NULL>", nested.toString());

    TableRecord read =
        NativeMetadata.readRecord(
            true,
            new String[] {"t"},
            NativeMetadata.tableMetadata(
                new String[] {"t"},
                1,
                null,
                NativeMetadata.reportedText(3, null, null),
                new Column[0],
                false,
                3,
                null,
                null),
            "c",
            "{}",
            -1);
    assertEquals(
        java.time.Instant.EPOCH.minusNanos(1000), ((TableRecord.Read) read).readAt());
  }

  @Test
  void aValueOutsideTheHeadersConstantsIsAnInternalError() {
    assertInternal(
        "the connector library returned an unknown table kind 5",
        () -> NativeMetadata.tableItem(new String[] {"t"}, 5, null));
    // The C value is unsigned.
    assertInternal(
        "the connector library returned an unknown unsupported reason 4294967295",
        () -> NativeMetadata.unsupportedType("x", -1));
    assertInternal(
        "the connector library returned an unknown unique kind 0",
        () -> NativeMetadata.unique("k", true, new String[] {"a"}, 0, null));
    assertInternal(
        "the connector library returned an unknown reported text state 4",
        () -> NativeMetadata.reportedText(4, null, null));
    assertInternal(
        "the connector library returned an unknown Analytics type kind 29",
        () -> NativeMetadata.simpleType(29));
    assertInternal(
        "the connector library returned DECIMAL Analytics type without its parameters",
        () -> NativeMetadata.simpleType(8));
    assertInternal(
        "the connector library returned an OTHER table kind without its term",
        () -> NativeMetadata.tableItem(new String[] {"t"}, 4, null));
    assertInternal(
        "the connector library returned reported text with a value state and no value",
        () -> NativeMetadata.reportedText(1, null, null));
    assertInternal(
        "the connector library returned constraints with a missing state and no reason",
        () ->
            NativeMetadata.tableMetadata(
                new String[] {"t"},
                1,
                null,
                NativeMetadata.reportedText(3, null, null),
                new Column[0],
                false,
                2,
                null,
                null));
  }

  private static void assertInternal(String message, Executable call) {
    ConnectorException error = assertThrows(ConnectorException.class, call);
    assertEquals(ErrorKind.INTERNAL, error.kind());
    assertEquals(message, error.getMessage());
  }

  @Test
  void nameFiltersAreSetsOfNamesOrEveryName() {
    assertEquals(Optional.empty(), NameFilter.all().names());
    assertEquals(null, NameFilter.all().toArray());
    assertEquals(NameFilter.of("a", "b"), NameFilter.of(List.of("b", "a", "a")));
    assertEquals(0, NameFilter.of().toArray().length);
    assertEquals("NameFilter[a, b]", NameFilter.of("a", "b").toString());
    assertThrows(NullPointerException.class, () -> NameFilter.of("a", null));
  }

  @Test
  void simpleTypesAreOneConstantPerKind() {
    for (AnalyticsType.Kind kind : AnalyticsType.Kind.values()) {
      if (kind.hasParameters()) {
        assertThrows(IllegalArgumentException.class, () -> AnalyticsType.of(kind));
      } else {
        assertEquals(kind, AnalyticsType.of(kind).kind());
        assertEquals(AnalyticsType.of(kind), NativeMetadata.simpleType(kind.code));
      }
    }
  }
}
