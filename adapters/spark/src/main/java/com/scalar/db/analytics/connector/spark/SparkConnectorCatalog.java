package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.DataSource;
import com.scalar.db.analytics.connector.NameFilter;
import com.scalar.db.analytics.connector.NamespaceEntry;
import com.scalar.db.analytics.connector.PushdownResult;
import com.scalar.db.analytics.connector.Session;
import com.scalar.db.analytics.connector.TableEntry;
import com.scalar.db.analytics.connector.TableRecord;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;
import org.apache.spark.SparkContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerApplicationEnd;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A read-only Spark catalog of one Data Source: its namespaces, its tables, and their schemas, read
 * through the connector library.
 *
 * <pre>
 * spark.sql.catalog.pg            = com.scalar.db.analytics.connector.spark.SparkConnectorCatalog
 * spark.sql.catalog.pg.connector  = postgresql
 * spark.sql.catalog.pg.option.host = ...
 * </pre>
 *
 * <p>A namespace is the Data Source's name path as it is: {@code pg.public.orders} is the table
 * {@code orders} of the PostgreSQL schema {@code public}, and with a Connector whose namespaces
 * have two names, {@code cat.test.public.orders} is the table {@code orders} of the namespace
 * {@code [test, public]}. Names are matched exactly, as the connector contract's name filters
 * match them.
 *
 * <p>The catalog opens its Data Source when Spark initializes it, and closes it when the Spark
 * application ends, since Spark never closes a catalog. Each request runs on a session of its own
 * from a pool, so the catalog may be called from several threads at once. Nothing is cached: each
 * call is one request to the Data Source, or two when a list comes back empty and the catalog
 * checks that the namespace exists.
 *
 * <p>Its tables are read with complete pushdown ({@link ConnectorScanBuilder}): the catalog plans
 * each read on a session of its pool, and Spark's executors open the Data Source themselves with
 * the catalog's options, which reads carry to them.
 *
 * <p>Connection option values may be credentials; the catalog writes none to a message, log,
 * {@code toString}, table property, or plan description.
 */
public final class SparkConnectorCatalog implements TableCatalog, SupportsNamespaces {
  private static final Logger logger = LoggerFactory.getLogger(SparkConnectorCatalog.class);

  /** A name part Spark writes without quotes. */
  private static final Pattern PLAIN_NAME = Pattern.compile("[a-zA-Z0-9_]*[a-zA-Z_][a-zA-Z0-9_]*");

  // Set by initialize, which Spark calls once before any other method; volatile so that every
  // thread sees them however it got the catalog.
  private volatile String name;
  private volatile CatalogConfiguration configuration;
  private volatile SessionPool sessions;

  /**
   * Reads the catalog's options, initializes the connector library if no one has
   * ({@link SparkConnectorLibrary#get()}), and opens the Data Source. When this throws, Spark does
   * not keep the catalog, and its next use initializes it again.
   *
   * <p>It warns of each secret connection option whose key {@code spark.redaction.regex} does not
   * match, naming the key, since Spark shows such a value in its UI and event log.
   *
   * @throws IllegalArgumentException if an option is invalid; the message names its key
   * @throws SparkConnectorException if the Data Source cannot be opened, such as for an unknown
   *     Connector or an invalid connection option
   */
  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    CatalogConfiguration configuration = CatalogConfiguration.read(name, options);
    DataSource dataSource;
    try {
      dataSource =
          SparkConnectorLibrary.get()
              .openDataSource(
                  configuration.connector,
                  configuration.options,
                  configuration.connectionTimeout);
    } catch (ConnectorException e) {
      throw SparkConnectorException.of(
          "open the Data Source of catalog " + name + " with Connector " + configuration.connector,
          e);
    }
    SessionPool sessions = new SessionPool(dataSource);
    try {
      // The driver's SparkContext, which exists since the library was initialized from its
      // configuration.
      SparkContext context = SparkContext.getOrCreate();
      warnOfUnredactedSecrets(
          name,
          configuration,
          context.getConf().get(
              CatalogConfiguration.REDACTION_REGEX_KEY,
              CatalogConfiguration.DEFAULT_REDACTION_REGEX));
      context.addSparkListener(new CloseAtApplicationEnd(name, sessions));
    } catch (RuntimeException | Error e) {
      sessions.close();
      throw e;
    }
    logger.info("Opened the Data Source of catalog {} with {}", name, configuration);
    this.name = name;
    this.configuration = configuration;
    this.sessions = sessions;
  }

  private static void warnOfUnredactedSecrets(
      String name, CatalogConfiguration configuration, String redactionRegex) {
    Pattern redaction;
    try {
      redaction = Pattern.compile(redactionRegex);
    } catch (PatternSyntaxException e) {
      // Spark fails on such a pattern itself.
      return;
    }
    for (String key :
        configuration.unredactedSecretKeys(
            name, SparkConnectorLibrary.get().staticInformation(), redaction)) {
      logger.warn(
          "{} holds a secret of Connector {}, but {} does not match its key, so Spark shows its"
              + " value in its UI and event log; extend {} to match it when the application"
              + " starts",
          key,
          configuration.connector,
          CatalogConfiguration.REDACTION_REGEX_KEY,
          CatalogConfiguration.REDACTION_REGEX_KEY);
    }
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  public String[][] listNamespaces() {
    return toArrays(readNamespaces().children(List.of()));
  }

  /** Lists the namespaces directly inside {@code namespace}. */
  @Override
  public String[][] listNamespaces(String[] namespace) throws NoSuchNamespaceException {
    List<String> path = List.of(namespace);
    Namespaces namespaces = readNamespaces();
    namespaces.check(path, this);
    return toArrays(namespaces.children(path));
  }

  /** Returns no metadata for a namespace that exists. */
  @Override
  public Map<String, String> loadNamespaceMetadata(String[] namespace)
      throws NoSuchNamespaceException {
    readNamespaces().check(List.of(namespace), this);
    return Collections.emptyMap();
  }

  /** Lists the tables of exactly {@code namespace}, not of the namespaces inside it. */
  @Override
  public Identifier[] listTables(String[] namespace) throws NoSuchNamespaceException {
    List<String> path = List.of(namespace);
    // The filter matches a namespace's own name, its last; the root has none, so it lists all.
    NameFilter filter =
        path.isEmpty() ? NameFilter.all() : NameFilter.of(path.get(path.size() - 1));
    List<TableEntry> entries =
        request(
            "list the tables of " + describeNamespace(path),
            session -> session.listTables(filter, NameFilter.all(), configuration.metadataTimeout));
    List<Identifier> tables = new ArrayList<>();
    boolean unreadable = false;
    for (TableEntry entry : entries) {
      if (entry.kind() == TableEntry.Kind.ITEM) {
        List<String> table = ((TableEntry.Item) entry).table();
        if (table.subList(0, table.size() - 1).equals(path)) {
          tables.add(Identifier.of(namespace, table.get(table.size() - 1)));
        }
      } else if (startsWith(path, ((TableEntry.Unreadable) entry).scope())) {
        unreadable = true;
      }
    }
    if (tables.isEmpty()) {
      // No table listed: the namespace may be empty, unreadable, or absent.
      if (unreadable) {
        throw new SparkConnectorException(
            "ScalarDB Analytics could not read the tables of "
                + describeNamespace(path)
                + " in catalog "
                + name);
      }
      readNamespaces().check(path, this);
    }
    return tables.toArray(new Identifier[0]);
  }

  /**
   * Reads the table's metadata and returns the table with its schema. A table that the connector
   * confirmed does not exist is reported as missing; one that the credential may not read, or that
   * was not found while the Data Source may hide it, fails instead, because it may exist.
   *
   * @throws NoSuchTableException if the table does not exist
   * @throws SparkConnectorException if the table may exist but cannot be read, or the request fails
   */
  @Override
  public Table loadTable(Identifier identifier) throws NoSuchTableException {
    List<String> names = new ArrayList<>(Arrays.asList(identifier.namespace()));
    names.add(identifier.name());
    String table = quote(names);
    TableRecord record =
        request(
                "read the table metadata of " + table,
                session ->
                    session.readTableMetadata(List.of(names), configuration.metadataTimeout))
            .records()
            .get(0);
    switch (record.kind()) {
      case COMPLETE:
      case INCOMPLETE:
        return new ConnectorTable(this, name + "." + quote(names), (TableRecord.Read) record);
      case DOES_NOT_EXIST:
        throw new NoSuchTableException(identifier);
      case PERMISSION_DENIED:
        throw new SparkConnectorException(
            "ScalarDB Analytics may not read " + table + ": the credential lacks the privilege");
      case NOT_FOUND:
        throw new SparkConnectorException(
            "ScalarDB Analytics could not find "
                + table
                + ", and whether it exists is unknown: the Data Source omits the tables that the"
                + " credential may not read");
    }
    throw new IllegalArgumentException("unknown table record kind " + record.kind());
  }

  /**
   * Spark 4.1 deprecates this method for one taking a {@code TableInfo}, which Spark 4.0 lacks and
   * which calls this one by default; Spark 4.0's other variant calls it too.
   */
  @Override
  @SuppressWarnings("deprecation")
  public Table createTable(
      Identifier identifier,
      Column[] columns,
      Transform[] partitions,
      Map<String, String> properties) {
    throw readOnly("create tables");
  }

  @Override
  public Table alterTable(Identifier identifier, TableChange... changes) {
    throw readOnly("alter tables");
  }

  @Override
  public boolean dropTable(Identifier identifier) {
    throw readOnly("drop tables");
  }

  @Override
  public boolean purgeTable(Identifier identifier) {
    throw readOnly("purge tables");
  }

  @Override
  public void renameTable(Identifier oldIdentifier, Identifier newIdentifier) {
    throw readOnly("rename tables");
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata) {
    throw readOnly("create namespaces");
  }

  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes) {
    throw readOnly("alter namespaces");
  }

  @Override
  public boolean dropNamespace(String[] namespace, boolean cascade) {
    throw readOnly("drop namespaces");
  }

  /** Names the catalog and its Connector, but none of the connection options' values. */
  @Override
  public String toString() {
    CatalogConfiguration current = configuration;
    return "SparkConnectorCatalog{"
        + name
        + (current == null ? "" : ", connector=" + current.connector)
        + "}";
  }

  private UnsupportedOperationException readOnly(String what) {
    return new UnsupportedOperationException(
        "ScalarDB Analytics catalog " + name + " is read-only: it cannot " + what);
  }

  /**
   * Plans one offered plan of a read of {@code table} on a session of the pool. The caller closes
   * a planned result's remote execution.
   *
   * @throws SparkConnectorException if planning fails
   */
  PushdownResult planPushdown(String table, byte[] offeredPlan) {
    return request("plan a read of " + table, session -> session.planPushdown(offeredPlan));
  }

  /** The catalog's options, which reads carry to the executors. */
  CatalogConfiguration configuration() {
    return configuration;
  }

  /** Runs one request on a session of the pool, reporting a library error with its action. */
  private <T> T request(String action, Function<Session, T> request) {
    try {
      return sessions.call(request);
    } catch (ConnectorException e) {
      throw SparkConnectorException.of(action + " in catalog " + name, e);
    }
  }

  /** Lists every namespace: the filter matches only a namespace's last name. */
  private Namespaces readNamespaces() {
    return new Namespaces(
        request(
            "list the namespaces",
            session ->
                session.listNamespaces(NameFilter.all(), configuration.metadataTimeout)));
  }

  private String describeNamespace(List<String> namespace) {
    return namespace.isEmpty() ? "the root namespace" : "namespace " + quote(namespace);
  }

  /** Writes a name path as Spark does: each part quoted with backticks unless it is plain. */
  static String quote(List<String> names) {
    return names.stream()
        .map(
            part ->
                PLAIN_NAME.matcher(part).matches()
                    ? part
                    : "`" + part.replace("`", "``") + "`")
        .collect(Collectors.joining("."));
  }

  private static boolean startsWith(List<String> path, List<String> prefix) {
    return path.size() >= prefix.size() && path.subList(0, prefix.size()).equals(prefix);
  }

  private static String[][] toArrays(Set<List<String>> namespaces) {
    return namespaces.stream().map(path -> path.toArray(new String[0])).toArray(String[][]::new);
  }

  /**
   * The Data Source's namespace list: the namespaces that were read, and the ranges that could not
   * be. Spark's namespaces include every prefix of a namespace, since Spark requires the parents of
   * an object to exist.
   */
  static final class Namespaces {
    private final List<List<String>> items = new ArrayList<>();
    private final List<List<String>> unreadable = new ArrayList<>();

    Namespaces(List<NamespaceEntry> entries) {
      for (NamespaceEntry entry : entries) {
        if (entry.kind() == NamespaceEntry.Kind.ITEM) {
          items.add(((NamespaceEntry.Item) entry).namespace());
        } else {
          unreadable.add(((NamespaceEntry.Unreadable) entry).scope());
        }
      }
    }

    /**
     * Returns whether the namespace exists: the root, a namespace read or a prefix of one, or a
     * prefix of a range that could not be read, which the source reported inside it.
     */
    boolean exists(List<String> path) {
      return path.isEmpty()
          || items.stream().anyMatch(item -> startsWith(item, path))
          || unreadable.stream()
              .anyMatch(scope -> scope.size() > path.size() && startsWith(scope, path));
    }

    /**
     * Throws unless the namespace exists: {@link NoSuchNamespaceException}, or {@link
     * SparkConnectorException} when the namespace lies in a range that could not be read, since
     * that does not mean that it is absent.
     */
    void check(List<String> path, SparkConnectorCatalog catalog) throws NoSuchNamespaceException {
      if (exists(path)) {
        return;
      }
      if (unreadable.stream().anyMatch(scope -> startsWith(path, scope))) {
        throw new SparkConnectorException(
            "ScalarDB Analytics could not read "
                + catalog.describeNamespace(path)
                + " in catalog "
                + catalog.name);
      }
      throw new NoSuchNamespaceException(path.toArray(new String[0]));
    }

    /** Returns the namespaces directly inside {@code path}, in the order the list gave them. */
    Set<List<String>> children(List<String> path) {
      Set<List<String>> children = new LinkedHashSet<>();
      for (List<String> item : items) {
        if (item.size() > path.size() && startsWith(item, path)) {
          children.add(item.subList(0, path.size() + 1));
        }
      }
      // A range that could not be read is not listed, but the namespaces holding it are.
      for (List<String> scope : unreadable) {
        if (scope.size() > path.size() + 1 && startsWith(scope, path)) {
          children.add(scope.subList(0, path.size() + 1));
        }
      }
      return children;
    }
  }

  /** Closes the catalog's sessions and Data Source when the Spark application ends. */
  private static final class CloseAtApplicationEnd extends SparkListener {
    private final String catalog;
    private final SessionPool sessions;

    CloseAtApplicationEnd(String catalog, SessionPool sessions) {
      this.catalog = catalog;
      this.sessions = sessions;
    }

    @Override
    public void onApplicationEnd(SparkListenerApplicationEnd applicationEnd) {
      sessions.close();
      logger.info("Closed the Data Source of catalog {}", catalog);
    }
  }
}
