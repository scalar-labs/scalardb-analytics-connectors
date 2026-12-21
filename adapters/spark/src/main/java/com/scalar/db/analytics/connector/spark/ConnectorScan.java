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
 * ("Planning" and "Execution in another process" in the adapter conventions).
 *
 * <p>Running a planned result's local plan is not supported yet, so only a result without one, a
 * complete pushdown, is adopted. Every filter is also applied by Spark, so the scan offers less
 * until a request is complete, in order:
 *
 * <ol>
 *   <li>the needed columns of the rows satisfying every translated filter;
 *   <li>the needed columns of every row, when there are filters;
 *   <li>the whole table, of whose columns Spark gets the needed ones.
 * </ol>
 *
 * <p>If none is complete, the scan fails rather than reading anything else. The adopted result is
 * kept as its encoded remote execution, which executors restore, and nothing native, so that a scan
 * Spark drops holds nothing to release. The read is one partition: a remote execution is one query
 * with one stream.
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

  /** The base schema's positions of the read schema's columns. */
  private final int[] projection;

  /** The adopted request, once planned. */
  private Adopted adopted;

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
      projection[i] =
          columns.stream().filter(column -> column.name.equals(name)).findFirst().get().position;
    }
  }

  /** A complete pushdown: its encoded remote execution and its stream's columns. */
  private static final class Adopted {
    final byte[] remoteExecution;
    final List<BaseColumn> stream;
    final List<Predicate> pushed;
    final boolean wholeTable;

    Adopted(
        byte[] remoteExecution,
        List<BaseColumn> stream,
        List<Predicate> pushed,
        boolean wholeTable) {
      this.remoteExecution = remoteExecution;
      this.stream = stream;
      this.pushed = pushed;
      this.wholeTable = wholeTable;
    }
  }

  /**
   * Plans the requests in order until one is complete, once.
   *
   * @throws SparkConnectorException if planning fails, or no request is complete
   */
  private synchronized Adopted adopted() {
    if (adopted != null) {
      return adopted;
    }
    if (readSchema.isEmpty()) {
      throw new SparkConnectorException(
          "ScalarDB Analytics cannot read " + table + ": it has no column with a Spark type");
    }
    List<int[]> projections = new ArrayList<>();
    List<List<Expression>> conditionLists = new ArrayList<>();
    projections.add(projection);
    conditionLists.add(conditions);
    if (!conditions.isEmpty()) {
      projections.add(projection);
      conditionLists.add(List.of());
    }
    projections.add(null);
    conditionLists.add(List.of());

    for (int attempt = 0; attempt < projections.size(); attempt++) {
      int[] columnsRead = projections.get(attempt);
      byte[] offeredPlan =
          OfferedPlans.plan(binding, base, columnsRead, conditionLists.get(attempt)).toByteArray();
      byte[] remoteExecution = adoptIfComplete(catalog.planPushdown(table, offeredPlan));
      if (remoteExecution != null) {
        List<BaseColumn> stream = new ArrayList<>();
        if (columnsRead == null) {
          stream.addAll(base);
        } else {
          for (int position : columnsRead) {
            stream.add(base.get(position));
          }
        }
        if (attempt > 0) {
          logger.info(
              "The Connector planned only request {} of a read of {}: {}",
              attempt + 1,
              table,
              columnsRead == null ? "the whole table" : "without its filters");
        }
        adopted =
            new Adopted(
                remoteExecution, stream, attempt == 0 ? offered : List.of(), columnsRead == null);
        return adopted;
      }
    }
    throw new SparkConnectorException(
        "ScalarDB Analytics could not plan a complete read of "
            + table
            + " in catalog "
            + catalog.name()
            + ": the Connector left part of every request to a local plan or could not plan it,"
            + " and the Spark adapter does not run local plans yet");
  }

  /**
   * Returns the encoded remote execution of a complete pushdown, or null for any other result,
   * whose remote execution is closed.
   */
  private byte[] adoptIfComplete(PushdownResult result) {
    if (result.kind() != PushdownResult.Kind.PLANNED) {
      return null;
    }
    PushdownResult.Planned planned = (PushdownResult.Planned) result;
    try (RemoteExecution remoteExecution = planned.remoteExecution()) {
      return planned.localPlan().isPresent() ? null : remoteExecution.encode();
    } catch (ConnectorException e) {
      throw SparkConnectorException.of(
          "encode the planned read of " + table + " in catalog " + catalog.name(), e);
    }
  }

  @Override
  public StructType readSchema() {
    return readSchema;
  }

  /**
   * Names the table, the columns the adopted request reads, and the predicates it applies, as Spark
   * shows them in plans and its UI; never a connection option. It plans the scan.
   */
  @Override
  public String description() {
    Adopted adopted = adopted();
    return "ScalarDBAnalyticsScan "
        + table
        + " PushedPredicates: ["
        + adopted.pushed.stream().map(Predicate::toString).collect(Collectors.joining(", "))
        + "], ReadColumns: ["
        + adopted.stream.stream().map(column -> column.name).collect(Collectors.joining(", "))
        + "]"
        + (adopted.wholeTable ? ", WholeTable" : "");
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
    return new ConnectorReaderFactory(
        catalog.name(), table, catalog.configuration(), adopted().stream, readSchema);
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
