package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.ConnectorException;
import com.scalar.db.analytics.connector.DataSource;
import com.scalar.db.analytics.connector.Operation;
import com.scalar.db.analytics.connector.RemoteExecution;
import com.scalar.db.analytics.connector.Session;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.spark.TaskContext;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;

/**
 * Reads one remote execution in a Spark task: it opens the Data Source with the catalog's settings,
 * opens a session, restores the remote execution, starts the read into an Arrow C stream, runs the
 * local plan, if any, over its batches, and returns them as Spark columns ("Reading", "Applying a
 * planned result", and "Execution in another process" in the adapter conventions).
 *
 * <p>Everything is opened per task and closed by {@link #close()}, which Spark calls when the task
 * ends, however it ends. Only the task's thread uses the session, the stream, and the batches; a
 * shared monitor thread cancels the read when Spark kills the task, since a pull waiting in native
 * code does not see the thread's interrupt.
 */
final class ConnectorPartitionReader implements PartitionReader<ColumnarBatch> {
  /** How often the monitor checks whether Spark killed a reading task. */
  static final long MONITOR_INTERVAL_MILLISECONDS = 100;

  private static final ScheduledThreadPoolExecutor MONITOR = monitor();

  private final ConnectorReaderFactory factory;

  /** What the reader opened, closed in reverse order. */
  private final Deque<AutoCloseable> opened = new ArrayDeque<>();

  private final Operation operation;
  private final ArrowReader reader;

  /** The reader's root, into which it loads each batch. */
  private final VectorSchemaRoot root;

  /** The local plan over the stream's columns. */
  private final LocalProgram.Bound program;

  private final ColumnarBatch batch;
  private final ScheduledFuture<?> monitor;
  private boolean closed;

  ConnectorPartitionReader(ConnectorReaderFactory factory, byte[] encodedRemoteExecution) {
    this.factory = factory;
    CatalogConfiguration configuration = factory.configuration;
    try {
      BufferAllocator allocator =
          ArrowUtils.rootAllocator()
              .newChildAllocator("ScalarDB Analytics read of " + factory.table, 0, Long.MAX_VALUE);
      opened.push(allocator);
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
            "open the Data Source of catalog "
                + factory.catalog
                + " with Connector "
                + configuration.connector,
            e);
      }
      opened.push(dataSource);
      try {
        Session session = dataSource.openSession();
        opened.push(session);
        // The read does not need the remote execution once it started.
        try (RemoteExecution remoteExecution =
                session.restoreRemoteExecution(encodedRemoteExecution);
            ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator)) {
          operation =
              session.startRead(remoteExecution, configuration.readTimeout, stream.memoryAddress());
          opened.push(operation);
          // Moves the stream into the reader, which releases it when closed.
          reader = Data.importArrayStream(allocator, stream);
          opened.push(reader);
        }
      } catch (ConnectorException e) {
        throw SparkConnectorException.of(action(), e);
      }
      root = reader.getVectorSchemaRoot();
      check(root.getSchema().getFields());
      // Only the columns the local plan reads need a Spark type.
      ColumnVector[] stream = new ColumnVector[factory.streamColumns.size()];
      for (int column : factory.program.columns()) {
        stream[column] = ArrowColumns.of(root.getVector(column), factory.streamTypes.get(column));
      }
      program = factory.program.bind(stream);
      batch = new ColumnarBatch(program.outputs);
      TaskContext task = TaskContext.get();
      monitor =
          task == null
              ? null
              : MONITOR.scheduleWithFixedDelay(
                  () -> cancelIfKilled(task),
                  MONITOR_INTERVAL_MILLISECONDS,
                  MONITOR_INTERVAL_MILLISECONDS,
                  TimeUnit.MILLISECONDS);
    } catch (IOException e) {
      closeOpened(e);
      throw new SparkConnectorException("ScalarDB Analytics could not " + action(), e);
    } catch (RuntimeException | Error e) {
      closeOpened(e);
      throw e;
    }
  }

  private static ScheduledThreadPoolExecutor monitor() {
    ScheduledThreadPoolExecutor monitor =
        new ScheduledThreadPoolExecutor(
            1,
            task -> {
              Thread thread = new Thread(task, "scalardb-analytics-read-monitor");
              thread.setDaemon(true);
              return thread;
            });
    // A closed read's check leaves the monitor when the read closes, not at its next run.
    monitor.setRemoveOnCancelPolicy(true);
    return monitor;
  }

  /** The reads the monitor checks: those open in a Spark task. */
  static int monitoredReads() {
    return MONITOR.getQueue().size();
  }

  private String action() {
    return "read " + factory.table + " in catalog " + factory.catalog;
  }

  /**
   * Checks the stream's schema against the planned one before anything is pulled; a difference is a
   * defect of the Connector, whose schema check passed ("Unexpected types" in the type model).
   */
  private void check(List<Field> fields) {
    List<String> planned = factory.streamColumns;
    for (int i = 0; i < Math.max(fields.size(), planned.size()); i++) {
      String received = i < fields.size() ? ArrowColumns.describe(fields.get(i)) : "nothing";
      String expected = i < planned.size() ? planned.get(i) : "nothing";
      if (!received.equals(expected)) {
        throw new SparkConnectorException(
            "ScalarDB Analytics could not "
                + action()
                + ": the Connector returned stream column "
                + (i + 1)
                + " as "
                + received
                + " where "
                + expected
                + " was planned");
      }
    }
  }

  private void cancelIfKilled(TaskContext task) {
    if (task.isInterrupted()) {
      try {
        operation.cancel();
      } catch (ConnectorException e) {
        // The read ends anyway: at its next pull, or at its timeout once its session is closed.
      }
    }
  }

  /**
   * Pulls the next batch with a row the local plan keeps. The first pull sends the query, and
   * starts the read's timeout.
   *
   * @throws SparkConnectorException if the read failed, with the library's error as its cause
   */
  @Override
  public boolean next() {
    if (closed) {
      return false;
    }
    while (true) {
      boolean loaded;
      try {
        loaded = reader.loadNextBatch();
      } catch (IOException e) {
        Optional<ConnectorException> error = operation.error();
        if (error.isPresent()) {
          throw SparkConnectorException.of(action(), error.get());
        }
        throw new SparkConnectorException("ScalarDB Analytics could not " + action(), e);
      }
      if (!loaded) {
        return false;
      }
      int rows = program.select(root.getRowCount());
      if (rows > 0) {
        batch.setNumRows(rows);
        return true;
      }
    }
  }

  /** The current batch, valid until the next call of {@link #next()}. */
  @Override
  public ColumnarBatch get() {
    return batch;
  }

  /**
   * Releases the stream, which stops a read that did not end, then closes the operation, the
   * session, the Data Source, and the allocator, whose close fails if a batch was leaked. Later
   * calls do nothing.
   */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    if (monitor != null) {
      monitor.cancel(false);
    }
    closeOpened(null);
  }

  /** Closes what was opened, in reverse; the first failure is thrown, or added to {@code cause}. */
  private void closeOpened(Throwable cause) {
    Throwable failure = null;
    while (!opened.isEmpty()) {
      try {
        opened.pop().close();
      } catch (Exception | Error e) {
        if (cause != null) {
          cause.addSuppressed(e);
        } else if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
    if (failure != null) {
      throw new SparkConnectorException(
          "ScalarDB Analytics could not close the read of " + factory.table, failure);
    }
  }
}
