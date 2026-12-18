package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Metadata requests to the test Connector's catalog, converted to Java objects, in a JVM of its
 * own. {@code TestCatalog} in {@code crates/connector-sdk/src/test_connector.rs} describes the
 * fixtures.
 */
class MetadataTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  private static DataSource dataSource;
  private static Session session;

  @BeforeAll
  static void open() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    dataSource = LIBRARY.openDataSource("test", Map.of("label", "java-metadata"));
    session = dataSource.openSession();
  }

  @AfterAll
  static void close() {
    session.close();
    dataSource.close();
  }

  private static NamespaceEntry namespace(String... names) {
    return new NamespaceEntry.Item(List.of(names));
  }

  private static final NamespaceEntry RESTRICTED_NAMESPACES =
      new NamespaceEntry.Unreadable(
          List.of("test", "restricted"), "permission denied for the namespace");
  private static final TableEntry RESTRICTED_TABLES =
      new TableEntry.Unreadable(
          List.of("test", "restricted"), "permission denied for the namespace");
  private static final TableEntry ORDERS =
      new TableEntry.Item(List.of("test", "public", "orders"), TableKind.TABLE, null);
  private static final TableEntry ORDER_VIEW =
      new TableEntry.Item(List.of("test", "public", "order_view"), TableKind.VIEW, null);
  private static final TableEntry EVENTS =
      new TableEntry.Item(
          List.of("test", "sales", "events"), TableKind.OTHER, "partitioned table");

  @Test
  void namespacesAreListedWithTheRangesThatCouldNotBeRead() {
    assertEquals(
        List.of(namespace("test", "public"), namespace("test", "sales"), RESTRICTED_NAMESPACES),
        session.listNamespaces(NameFilter.all(), TIMEOUT));
    assertEquals(
        List.of(namespace("test", "sales")),
        session.listNamespaces(NameFilter.of("sales", "nowhere"), TIMEOUT));
    // A filter of no names matches none.
    assertEquals(List.of(), session.listNamespaces(NameFilter.of(), TIMEOUT));

    NamespaceEntry.Unreadable restricted =
        (NamespaceEntry.Unreadable)
            session.listNamespaces(NameFilter.of("restricted"), TIMEOUT).get(0);
    assertEquals(NamespaceEntry.Kind.UNREADABLE, restricted.kind());
    assertEquals(List.of("test", "restricted"), restricted.scope());
    assertEquals("permission denied for the namespace", restricted.reason());
    // The reason may carry Data Source text, so it stays out of toString.
    assertEquals("NamespaceEntry.Unreadable[test, restricted]", restricted.toString());
  }

  @Test
  void tablesAreListedAcrossNamespacesWithTheirKinds() {
    assertEquals(
        List.of(ORDERS, ORDER_VIEW, EVENTS, RESTRICTED_TABLES),
        session.listTables(NameFilter.all(), NameFilter.all(), TIMEOUT));
    assertEquals(
        List.of(ORDERS),
        session.listTables(NameFilter.of("public"), NameFilter.of("orders"), TIMEOUT));
    assertEquals(
        List.of(EVENTS, RESTRICTED_TABLES),
        session.listTables(NameFilter.all(), NameFilter.of("events"), TIMEOUT));
    assertEquals(List.of(), session.listTables(NameFilter.of(), NameFilter.all(), TIMEOUT));

    TableEntry.Item events =
        (TableEntry.Item)
            session.listTables(NameFilter.of("sales"), NameFilter.all(), TIMEOUT).get(0);
    assertEquals(TableEntry.Kind.ITEM, events.kind());
    assertEquals(TableKind.OTHER, events.tableKind());
    assertEquals(Optional.of("partitioned table"), events.otherKind());
    assertEquals("TableEntry.Item[test, sales, events]{OTHER partitioned table}", events.toString());
    assertEquals(Optional.empty(), ((TableEntry.Item) ORDERS).otherKind());
  }

  @Test
  void everyRecordStateIsReturnedInRequestOrder() {
    TableMetadataResult result =
        session.readTableMetadata(
            List.of(
                List.of("test", "public", "missing"),
                List.of("test", "public", "orders"),
                List.of("test", "sales", "events"),
                List.of("test", "public", "secret"),
                List.of("test", "public", "hidden")),
            TIMEOUT);
    List<TableRecord> records = result.records();
    assertEquals(5, records.size());

    assertEquals(TableRecord.Kind.DOES_NOT_EXIST, records.get(0).kind());
    assertEquals(new TableRecord.DoesNotExist(List.of("test", "public", "missing")), records.get(0));

    assertEquals(TableRecord.Kind.COMPLETE, records.get(1).kind());
    assertTrue(((TableRecord.Read) records.get(1)).isComplete());
    assertEquals(TableRecord.Kind.INCOMPLETE, records.get(2).kind());
    assertFalse(((TableRecord.Read) records.get(2)).isComplete());

    TableRecord.PermissionDenied secret = (TableRecord.PermissionDenied) records.get(3);
    assertEquals(TableRecord.Kind.PERMISSION_DENIED, secret.kind());
    assertEquals(List.of("test", "public", "secret"), secret.table());
    assertEquals("permission denied for the table", secret.reason());
    assertEquals("TableRecord.PermissionDenied[test, public, secret]", secret.toString());

    TableRecord.NotFound hidden = (TableRecord.NotFound) records.get(4);
    assertEquals(TableRecord.Kind.NOT_FOUND, hidden.kind());
    assertEquals("the catalog may hide the table", hidden.reason());
    assertEquals("TableRecord.NotFound[test, public, hidden]", hidden.toString());

    assertEquals(new Component("test", "0.1.0"), result.retrieval().connector());
    // The test Connector reads its source directly.
    assertEquals(Optional.empty(), result.retrieval().adbcDriver());
    assertEquals(libraryVersion(), result.retrieval().libraryVersion());
  }

  @Test
  void aCompleteTableHasItsColumnsConstraintsAndSourceMetadata() {
    TableRecord.Read orders = read("test", "public", "orders");
    assertEquals(List.of("test", "public", "orders"), orders.table());
    assertEquals(Instant.ofEpochSecond(1_700_000_000), orders.readAt());
    assertEquals("test", orders.sourceMetadata().connector());
    assertTrue(orders.sourceMetadata().json().contains("\"orders\""));

    List<String> table = List.of("test", "public", "orders");
    TableMetadata expected =
        new TableMetadata(
            table,
            TableKind.TABLE,
            null,
            new Reported.Value<>("16384"),
            List.of(
                new Column(
                    "id",
                    1,
                    false,
                    new Reported.Value<>("1"),
                    new ColumnType.Mapped("int8", AnalyticsType.BIG_INT)),
                new Column(
                    "amount",
                    2,
                    true,
                    new Reported.Value<>("2"),
                    new ColumnType.Mapped(
                        "numeric(10,2)", new AnalyticsType.DecimalType(10, 2))),
                new Column(
                    "reference",
                    3,
                    true,
                    new Reported.Value<>("3"),
                    new ColumnType.Mapped("uuid", AnalyticsType.UUID)),
                new Column(
                    "tags",
                    4,
                    true,
                    new Reported.Value<>("4"),
                    new ColumnType.Mapped(
                        "_text", new AnalyticsType.ArrayType(AnalyticsType.TEXT, true))),
                new Column(
                    "area",
                    5,
                    true,
                    new Reported.Value<>("5"),
                    new ColumnType.Unsupported("geometry", UnsupportedReason.NOT_MAPPED))),
            false,
            new Reported.Value<>(
                List.of(
                    new Constraint.PrimaryKey("orders_pkey", true, List.of("id")),
                    new Constraint.Unique(
                        "orders_reference_key",
                        true,
                        List.of("reference"),
                        UniqueKind.INDEX,
                        "(amount > 0)"),
                    new Constraint.ForeignKey(
                        "orders_customer_fkey",
                        false,
                        List.of("id"),
                        List.of("test", "public", "customers"),
                        List.of("customer_id")),
                    new Constraint.Check("orders_amount_check", true, "(amount >= 0)"))));
    assertEquals(expected, orders.tableMetadata());
    assertEquals(expected.hashCode(), orders.tableMetadata().hashCode());

    List<Constraint> constraints =
        ((Reported.Value<List<Constraint>>) orders.tableMetadata().constraints()).get();
    assertEquals(
        List.of(
            Constraint.Kind.PRIMARY_KEY,
            Constraint.Kind.UNIQUE,
            Constraint.Kind.FOREIGN_KEY,
            Constraint.Kind.CHECK),
        constraints.stream().map(Constraint::kind).collect(java.util.stream.Collectors.toList()));
    assertEquals(
        "UNIQUE orders_reference_key INDEX [reference] WHERE (amount > 0)",
        constraints.get(1).toString());
    assertEquals(
        "FOREIGN_KEY orders_customer_fkey [id] REFERENCES [test, public, customers][customer_id]"
            + " NOT ENFORCED",
        constraints.get(2).toString());
    // A CHECK expression is schema, which toString shows.
    assertEquals("CHECK orders_amount_check ((amount >= 0))", constraints.get(3).toString());
    assertEquals(
        "Column{5 area: geometry -> unsupported (NOT_MAPPED), sourceId=Value[5]}",
        orders.tableMetadata().columns().get(4).toString());
    // The document stays out of toString.
    assertFalse(orders.toString().contains("fixture"));
  }

  @Test
  void anIncompleteTableNamesItsMissingItemsWithoutPrintingTheirReasons() {
    TableRecord.Read events = read("test", "sales", "events");
    TableMetadata metadata = events.tableMetadata();
    assertEquals(TableKind.OTHER, metadata.tableKind());
    assertEquals(Optional.of("partitioned table"), metadata.otherKind());
    assertEquals(
        new Reported.Missing<String>("the table identifier is not readable"), metadata.sourceId());
    assertEquals(Reported.Kind.MISSING, metadata.sourceId().kind());
    assertEquals(Optional.empty(), metadata.sourceId().value());
    assertTrue(metadata.columnsMayBeHidden());
    assertEquals(
        "the constraints are not readable",
        ((Reported.Missing<List<Constraint>>) metadata.constraints()).reason());

    Column payload = metadata.columns().get(0);
    assertEquals(ColumnType.Kind.UNREAD, payload.type().kind());
    assertEquals("the column type is not readable", ((ColumnType.Unread) payload.type()).reason());
    assertEquals(
        new Reported.Missing<String>("the column identifier is not readable"), payload.sourceId());

    String text = events.toString();
    assertFalse(text.contains("not readable"), text);
    assertTrue(text.contains("INCOMPLETE"), text);
  }

  @Test
  void itemsNotOfferedLeaveATableComplete() {
    TableRecord.Read view = read("test", "public", "order_view");
    assertTrue(view.isComplete());
    TableMetadata metadata = view.tableMetadata();
    assertEquals(TableKind.VIEW, metadata.tableKind());
    assertEquals(Reported.Kind.NOT_OFFERED, metadata.sourceId().kind());
    assertEquals(new Reported.NotOffered<List<Constraint>>(), metadata.constraints());
    assertEquals(Optional.empty(), metadata.constraints().value());
  }

  @Test
  void everyAnalyticsTypeKindIsConverted() {
    List<Column> columns = read("test", "values").tableMetadata().columns();
    Set<AnalyticsType.Kind> kinds = EnumSet.noneOf(AnalyticsType.Kind.class);
    for (Column column : columns) {
      kinds.add(((ColumnType.Mapped) column.type()).analyticsType().kind());
    }
    assertEquals(EnumSet.allOf(AnalyticsType.Kind.class), kinds);

    assertSame(AnalyticsType.BOOLEAN, type(columns, "b"));
    assertSame(AnalyticsType.UNSIGNED_BIG_INT, type(columns, "u64"));
    assertSame(AnalyticsType.TIME_WITH_TIME_ZONE, type(columns, "tz"));
    assertEquals(new AnalyticsType.DecimalType(9, 2), type(columns, "d32"));
    assertEquals(new AnalyticsType.DecimalType(38, 2), type(columns, "d128"));
    AnalyticsType.DecimalType negative = (AnalyticsType.DecimalType) type(columns, "neg");
    assertEquals(10, negative.precision());
    assertEquals(-2, negative.scale());
    assertEquals(new AnalyticsType.EnumType(List.of("pending", "done")), type(columns, "e"));
    assertEquals(new AnalyticsType.ArrayType(AnalyticsType.TEXT, true), type(columns, "arr"));
    assertEquals(
        new AnalyticsType.MapType(AnalyticsType.TEXT, AnalyticsType.BIG_INT, true),
        type(columns, "m"));
    AnalyticsType.StructType struct = (AnalyticsType.StructType) type(columns, "st");
    assertEquals(
        List.of(new AnalyticsType.Field("f", AnalyticsType.BIG_INT, true)), struct.fields());
    assertEquals("STRUCT<f: BIG_INT>", struct.toString());
    assertEquals("MAP<TEXT, BIG_INT>", type(columns, "m").toString());
    assertEquals("DECIMAL(10, -2)", negative.toString());
  }

  @Test
  void requestsWithoutATimeoutReturnTheSameResults() {
    assertEquals(
        session.listNamespaces(NameFilter.all(), TIMEOUT),
        session.listNamespaces(NameFilter.all()));
    assertEquals(
        session.listTables(NameFilter.all(), NameFilter.all(), TIMEOUT),
        session.listTables(NameFilter.all(), NameFilter.all()));
    List<List<String>> tables = List.of(List.of("test", "public", "orders"));
    assertEquals(session.readTableMetadata(tables, TIMEOUT), session.readTableMetadata(tables));
    try (Cancellation cancellation = LIBRARY.createCancellation()) {
      assertEquals(4, session.listTables(NameFilter.all(), NameFilter.all(), cancellation).size());
      assertEquals(
          session.listNamespaces(NameFilter.all()),
          session.listNamespaces(NameFilter.all(), cancellation));
      assertEquals(1, session.readTableMetadata(tables, cancellation).records().size());
    }
  }

  @Test
  void inputTheCApiRejectsIsAnInvalidRequest() {
    ConnectorException noNames =
        assertThrows(
            ConnectorException.class,
            () -> session.readTableMetadata(List.of(List.of()), TIMEOUT));
    assertEquals(ErrorKind.INVALID_REQUEST, noNames.kind());

    ConnectorException nul =
        assertThrows(
            ConnectorException.class,
            () -> session.readTableMetadata(List.of(List.of("test", "a\0b")), TIMEOUT));
    assertEquals(ErrorKind.INVALID_REQUEST, nul.kind());
    assertEquals("a table name contains U+0000", nul.getMessage());

    ConnectorException filter =
        assertThrows(
            ConnectorException.class,
            () -> session.listTables(NameFilter.all(), NameFilter.of("a\0b"), TIMEOUT));
    assertEquals("a table name contains U+0000", filter.getMessage());

    assertThrows(
        IllegalArgumentException.class,
        () -> session.listNamespaces(NameFilter.all(), Duration.ZERO));
    assertThrows(
        IllegalArgumentException.class,
        () -> session.listNamespaces(NameFilter.all(), Duration.ofMillis(-1)));
    assertThrows(
        NullPointerException.class,
        () -> session.readTableMetadata(List.of(java.util.Arrays.asList("a", null)), TIMEOUT));
    assertThrows(
        NullPointerException.class,
        () -> session.listNamespaces(NameFilter.all(), TIMEOUT, null));
    assertThrows(NullPointerException.class, () -> session.listNamespaces(null));
    assertThrows(
        NullPointerException.class,
        () -> session.listNamespaces(NameFilter.all(), (Duration) null));
    assertThrows(
        NullPointerException.class,
        () -> session.listNamespaces(NameFilter.all(), (Cancellation) null));
    assertThrows(
        NullPointerException.class,
        () -> session.listTables(NameFilter.all(), NameFilter.all(), (Cancellation) null));
    assertThrows(
        NullPointerException.class,
        () -> session.readTableMetadata(List.of(List.of("test", "a")), (Cancellation) null));
    // The session is still usable.
    assertEquals(4, session.listTables(NameFilter.all(), NameFilter.all(), TIMEOUT).size());
  }

  @Test
  void aDataSourceErrorFailsTheWholeRequest() {
    ConnectorException error =
        assertThrows(
            ConnectorException.class,
            () ->
                session.readTableMetadata(
                    List.of(List.of("test", "public", "orders"), List.of("test", "public", "fail")),
                    TIMEOUT));
    assertEquals(ErrorKind.DATA_SOURCE, error.kind());
    assertEquals(Optional.of("40001"), error.dataSourceCode());
    assertEquals(Optional.of("could not serialize\0access"), error.dataSourceMessage());
    assertFalse(error.toString().contains("serialize"));
    // The session accepts the next request.
    assertEquals(1, session.readTableMetadata(List.of(List.of("test", "public", "orders")), TIMEOUT)
        .records().size());
  }

  @Test
  void aPanicInTheCatalogIsAnInternalError() {
    try (Session other = dataSource.openSession()) {
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> other.listNamespaces(NameFilter.of("panic"), TIMEOUT));
      assertEquals(ErrorKind.INTERNAL, error.kind());
    }
  }

  private static TableRecord.Read read(String... table) {
    TableMetadataResult result = session.readTableMetadata(List.of(List.of(table)), TIMEOUT);
    return (TableRecord.Read) result.records().get(0);
  }

  private static AnalyticsType type(List<Column> columns, String name) {
    for (Column column : columns) {
      if (column.name().equals(name)) {
        return ((ColumnType.Mapped) column.type()).analyticsType();
      }
    }
    throw new AssertionError("no column " + name);
  }

  private static String libraryVersion() {
    Matcher matcher =
        Pattern.compile("\"library_version\"\\s*:\\s*\"([^\"]+)\"")
            .matcher(LIBRARY.staticInformation());
    assertTrue(matcher.find());
    return matcher.group(1);
  }
}
