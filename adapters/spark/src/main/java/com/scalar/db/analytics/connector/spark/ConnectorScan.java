package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.PushdownResult;
import com.scalar.db.analytics.connector.RemoteExecution;
import io.substrait.proto.Expression;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The scan of one table: one complete request of its read, which it plans on the driver when Spark
 * first needs its batch or its description, and the read of the adopted result on an executor
 * ("Planning", "Applying a planned result", and "Execution in another process" in the adapter
 * conventions).
 *
 * <p>A planned result is adopted when the adapter can install it: complete, or with a local plan
 * the adapter lowers ({@link LocalPlans}), which the reader then runs over the remote output. A
 * result it cannot install is rejected whole and changes nothing. Every filter is also applied by
 * Spark, so the scan is correct whichever filters the adopted request has, and it tries, in order:
 *
 * <ol>
 *   <li>the needed columns of the rows satisfying every translated filter;
 *   <li>the needed columns of every row, when there are filters.
 * </ol>
 *
 * <p>If neither is adopted, the scan fails rather than reading anything else. The adopted result is
 * kept as its encoded remote execution, which executors restore, and its local program, and
 * nothing native, so that a scan Spark drops holds nothing to release. The read is one partition:
 * a remote execution is one query with one stream.
 */
final class ConnectorScan implements Scan, Batch {
  private static final Logger logger = LoggerFactory.getLogger(ConnectorScan.class);

  private final SparkConnectorCatalog catalog;
  private final String table;
  private final List<String> binding;
  private final List<BaseColumn> base;
  private final StructType readSchema;
  private final List<Expression> conditions;
  private final List<Predicate> offered;

  /** The base schema's columns of the read schema's columns, in its order. */
  private final List<BaseColumn> requested = new ArrayList<>();

  /** The base schema's positions of the read schema's columns. */
  private final int[] projection;

  /** The adopted request, once planned. */
  private Adopted adopted;

  /** The number of requests planned. */
  private int requests;

  /**
   * @param required the columns Spark needs, with their whole types
   * @param schema the table's Spark schema
   * @param columns the base schema's columns that Spark sees
   * @param conditions the translated filters
   * @param offered the predicates the conditions translate
   */
  ConnectorScan(
      SparkConnectorCatalog catalog,
      String table,
      List<String> binding,
      List<BaseColumn> base,
      StructType required,
      StructType schema,
      List<BaseColumn> columns,
      List<Expression> conditions,
      List<Predicate> offered) {
    this.catalog = catalog;
    this.table = table;
    this.binding = binding;
    this.base = base;
    this.conditions = conditions;
    this.offered = offered;
    // Spark may need only the rows, as for count(*): the scan then reads one column.
    this.readSchema =
        required.isEmpty() && !columns.isEmpty()
            ? new StructType().add(schema.apply(columns.get(0).name))
            : required;
    this.projection = new int[readSchema.size()];
    for (int i = 0; i < projection.length; i++) {
      String name = readSchema.fields()[i].name();
      BaseColumn column =
          columns.stream().filter(c -> c.name.equals(name)).findFirst().orElseThrow();
      requested.add(column);
      projection[i] = column.position;
    }
  }

  /** An installed result: its encoded remote execution and what the reader does with it. */
  private static final class Adopted {
    final byte[] remoteExecution;
    final LocalPlans.Applied applied;
    final List<Predicate> pushed;

    Adopted(byte[] remoteExecution, LocalPlans.Applied applied, List<Predicate> pushed) {
      this.remoteExecution = remoteExecution;
      this.applied = applied;
      this.pushed = pushed;
    }
  }

  /**
   * Plans the requests in order until a result is adopted, once.
   *
   * @throws SparkConnectorException if planning fails, or no result is adopted
   */
  private synchronized Adopted adopted() {
    if (adopted != null) {
      return adopted;
    }
    if (readSchema.isEmpty()) {
      throw new SparkConnectorException(
          "ScalarDB Analytics cannot read " + table + ": it has no column with a Spark type");
    }
    List<List<Expression>> requestConditions = new ArrayList<>();
    requestConditions.add(conditions);
    if (!conditions.isEmpty()) {
      requestConditions.add(List.of());
    }
    for (int attempt = 0; attempt < requestConditions.size(); attempt++) {
      List<Expression> attempted = requestConditions.get(attempt);
      byte[] offeredPlan = OfferedPlans.plan(binding, base, projection, attempted).toByteArray();
      requests++;
      Adopted result =
          adoptIfInstallable(
              catalog.planPushdown(table, offeredPlan),
              attempt + 1,
              attempted.isEmpty() ? List.of() : offered);
      if (result != null) {
        if (attempt > 0) {
          logger.info(
              "The Spark adapter adopted request {} of a read of {}: without its filters",
              attempt + 1,
              table);
        }
        adopted = result;
        return adopted;
      }
    }
    throw new SparkConnectorException(
        "ScalarDB Analytics could not plan a read of "
            + table
            + " in catalog "
            + catalog.name()
            + ": the Connector did not plan any request, or planned only results whose local"
            + " plan the Spark adapter cannot run");
  }

  /**
   * Returns the adopted state of a result the adapter can install, or null for any other result.
   * The result's remote execution is closed either way: an adopted one is kept encoded.
   */
  private Adopted adoptIfInstallable(PushdownResult result, int request, List<Predicate> pushed) {
    if (result.kind() != PushdownResult.Kind.PLANNED) {
      // The reason may hold the Data Source's text, so it stays out of the log.
      logger.debug("The Connector did not plan request {} of a read of {}", request, table);
      return null;
    }
    PushdownResult.Planned planned = (PushdownResult.Planned) result;
    try (RemoteExecution remoteExecution = planned.remoteExecution()) {
      LocalPlans.Applied applied;
      try {
        applied =
            LocalPlans.apply(
                planned.remotePlan(), planned.localPlan(), binding, base, requested);
      } catch (LocalPlans.Rejected e) {
        logger.info(
            "The Spark adapter rejected the planned result of request {} of a read of {}: {}",
            request,
            table,
            e.getMessage());
        return null;
      } catch (IllegalStateException e) {
        throw new SparkConnectorException(
            "ScalarDB Analytics could not plan a read of " + table + " in catalog "
                + catalog.name(),
            e);
      }
      return new Adopted(remoteExecution.encode(), applied, pushed);
    } catch (ConnectorException e) {
      throw SparkConnectorException.of(
          "encode the planned read of " + table + " in catalog " + catalog.name(), e);
    }
  }

  /** The number of requests the scan planned: 0 before it plans. */
  synchronized int requests() {
    return requests;
  }

  @Override
  public StructType readSchema() {
    return readSchema;
  }

  /**
   * Names the table, the predicates of the adopted request, the columns its remote plan reads, and
   * the operators of its local plan, as Spark shows them in plans and its UI; never a connection
   * option. It plans the scan.
   */
  @Override
  public String description() {
    Adopted adopted = adopted();
    return "ScalarDBAnalyticsScan "
        + table
        + " PushedPredicates: ["
        + adopted.pushed.stream().map(Predicate::toString).collect(Collectors.joining(", "))
        + "], ReadColumns: ["
        + adopted.applied.remote.stream()
            .map(column -> column.name)
            .collect(Collectors.joining(", "))
        + "], LocalPlan: ["
        + String.join(", ", adopted.applied.localOperators)
        + "]";
  }

  /** The description once the scan is planned; it never plans. */
  @Override
  public synchronized String toString() {
    return adopted == null ? "ScalarDBAnalyticsScan " + table + " (not planned)" : description();
  }

  /** Plans the scan. */
  @Override
  public Batch toBatch() {
    adopted();
    return this;
  }

  @Override
  public InputPartition[] planInputPartitions() {
    return new InputPartition[] {new RemoteReadPartition(adopted().remoteExecution)};
  }

  @Override
  public PartitionReaderFactory createReaderFactory() {
    Adopted adopted = adopted();
    return new ConnectorReaderFactory(
        catalog.name(),
        table,
        catalog.configuration(),
        adopted.applied.remote,
        readSchema,
        adopted.applied.program);
  }

  /** The partition of a read: the encoded remote execution, which holds no credentials. */
  static final class RemoteReadPartition implements InputPartition {
    private static final long serialVersionUID = 1L;

    final byte[] remoteExecution;

    RemoteReadPartition(byte[] remoteExecution) {
      this.remoteExecution = remoteExecution;
    }

    /** Leaves out the remote execution, which holds the query's literals. */
    @Override
    public String toString() {
      return "RemoteReadPartition{" + remoteExecution.length + " bytes}";
    }
  }
}
