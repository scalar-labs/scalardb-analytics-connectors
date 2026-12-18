package com.scalar.db.analytics.connector;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * A session: one connection to a Data Source, running at most one request at a time. Opened with
 * {@link DataSource#openSession()}; open as many as the concurrent requests needed.
 *
 * <p>As "Units and concurrency" in the connector contract requires, a session is used from one
 * thread at a time. {@link #close()} may still be called from another thread: it waits for the call
 * running on the session to return, and calls after it throw {@link IllegalStateException}.
 *
 * <p>Close the operations of a session before it: once the session is closed, the library no
 * longer cancels them ({@link Operation}).
 *
 * <p><b>Pushdown planning and reads.</b> {@link #planPushdown} plans one offered Substrait plan,
 * and {@link #startRead} starts a read of the planned {@link RemoteExecution}, or of one {@link
 * #restoreRemoteExecution restored} from another process. Both hold the session: while a read's
 * stream has been neither pulled to its end nor released, planning or starting another read on the
 * session throws {@link ConnectorException} of kind {@link ErrorKind#INVALID_STATE}, and the read
 * keeps running ("Units and concurrency" in the connector contract). Plan on another session while
 * a read is open.
 *
 * <p><b>Metadata requests.</b> {@link #listNamespaces}, {@link #listTables}, and {@link
 * #readTableMetadata} each send one request and return its whole result, converted to Java
 * objects; nothing of the library's result stays behind ("Requests and results" and "Metadata
 * requests" in the connector contract). A request that fails throws, and returns nothing of what
 * it read before.
 *
 * <ul>
 *   <li>Each takes a timeout, which counts from the call; a request that exceeds it is stopped and
 *       throws {@link ConnectorException} of kind {@link ErrorKind#TIMEOUT}. Each also has an
 *       overload without a timeout, which sets no limit on the request, as {@link
 *       ConnectorLibrary#openDataSource(String, java.util.Map)} does on connecting; such a request
 *       runs until it returns, or until its cancellation stops it.
 *   <li>Each may take a {@link Cancellation}, which another thread cancels to stop the request; the
 *       request then throws {@link ConnectorException} of kind {@link ErrorKind#CANCELLATION}, as
 *       does a request given a cancellation that was already cancelled, before anything is sent.
 *   <li>A target the credential cannot read is part of the result, not an error ("Missing
 *       information"); the errors are those of "Cancellation and errors for metadata", such as
 *       {@link ErrorKind#DATA_SOURCE} or {@link ErrorKind#CONNECTION}.
 *   <li>After a cancellation, timeout, or error, the connector decides whether the session remains
 *       usable; one that is not throws {@link ErrorKind#INVALID_STATE} for the next request, and is
 *       closed and opened again.
 * </ul>
 *
 * <p>A request holds the session open, and its cancellation too, until it returns: {@link
 * #close()} or {@link Cancellation#close()} from another thread waits for it, so cancel a request
 * before closing what it uses. A close does not throw instead, because the caller could not close
 * the handle then, and the library does not let a handle be freed while a call uses it. Making a
 * close stop the running request is tracked in scalar-labs/scalardb-analytics-connectors#92.
 */
public final class Session implements AutoCloseable {
  private final String connector;
  private final NativeHandle handle;

  /** Takes ownership of an open {@code session} handle. */
  Session(String connector, long handle) {
    this.connector = connector;
    this.handle = new NativeHandle("session", handle, NativeMethods::sessionClose);
  }

  /**
   * Lists the namespaces whose names match a filter, with no limit on the request's time.
   *
   * @see #listNamespaces(NameFilter, Duration, Cancellation)
   */
  public List<NamespaceEntry> listNamespaces(NameFilter namespaces) {
    return listNamespaces(namespaces, 0, null, false);
  }

  /**
   * Lists the namespaces whose names match a filter, with a cancellation and no limit on the
   * request's time.
   *
   * @see #listNamespaces(NameFilter, Duration, Cancellation)
   */
  public List<NamespaceEntry> listNamespaces(NameFilter namespaces, Cancellation cancellation) {
    return listNamespaces(namespaces, 0, cancellation, true);
  }

  /**
   * Lists the namespaces whose names match a filter.
   *
   * @see #listNamespaces(NameFilter, Duration, Cancellation)
   */
  public List<NamespaceEntry> listNamespaces(NameFilter namespaces, Duration timeout) {
    return listNamespaces(namespaces, timeoutMilliseconds(timeout), null, false);
  }

  /**
   * Lists the namespaces whose names match a filter, with a cancellation.
   *
   * <p>The result has an entry per namespace, and an {@link NamespaceEntry.Unreadable} entry per
   * range whose namespaces could not be read.
   *
   * @param timeout the limit on the request, rounded up to whole milliseconds
   * @throws ConnectorException as {@link Session} describes
   * @throws IllegalStateException if the session or the cancellation is closed
   * @throws IllegalArgumentException if the timeout is not positive
   */
  public List<NamespaceEntry> listNamespaces(
      NameFilter namespaces, Duration timeout, Cancellation cancellation) {
    return listNamespaces(namespaces, timeoutMilliseconds(timeout), cancellation, true);
  }

  private List<NamespaceEntry> listNamespaces(
      NameFilter namespaces,
      long timeoutMilliseconds,
      Cancellation cancellation,
      boolean cancellable) {
    String[] filter = Objects.requireNonNull(namespaces, "namespaces").toArray();
    return List.of(
        request(
            timeoutMilliseconds,
            cancellation,
            cancellable,
            (session, milliseconds, cancel) ->
                NativeMethods.namespaceList(session, filter, milliseconds, cancel)));
  }

  /**
   * Lists the tables of the matching namespaces whose names match a filter, with no limit on the
   * request's time.
   *
   * @see #listTables(NameFilter, NameFilter, Duration, Cancellation)
   */
  public List<TableEntry> listTables(NameFilter namespaces, NameFilter tables) {
    return listTables(namespaces, tables, 0, null, false);
  }

  /**
   * Lists the tables of the matching namespaces whose names match a filter, with a cancellation
   * and no limit on the request's time.
   *
   * @see #listTables(NameFilter, NameFilter, Duration, Cancellation)
   */
  public List<TableEntry> listTables(
      NameFilter namespaces, NameFilter tables, Cancellation cancellation) {
    return listTables(namespaces, tables, 0, cancellation, true);
  }

  /**
   * Lists the tables of the matching namespaces whose names match a filter.
   *
   * @see #listTables(NameFilter, NameFilter, Duration, Cancellation)
   */
  public List<TableEntry> listTables(NameFilter namespaces, NameFilter tables, Duration timeout) {
    return listTables(namespaces, tables, timeoutMilliseconds(timeout), null, false);
  }

  /**
   * Lists the tables of the matching namespaces whose names match a filter, with a cancellation.
   * The list spans every matching namespace.
   *
   * <p>The result has an entry per table, and an {@link TableEntry.Unreadable} entry per range
   * whose tables could not be read.
   *
   * @param timeout the limit on the request, rounded up to whole milliseconds
   * @throws ConnectorException as {@link Session} describes
   * @throws IllegalStateException if the session or the cancellation is closed
   * @throws IllegalArgumentException if the timeout is not positive
   */
  public List<TableEntry> listTables(
      NameFilter namespaces, NameFilter tables, Duration timeout, Cancellation cancellation) {
    return listTables(namespaces, tables, timeoutMilliseconds(timeout), cancellation, true);
  }

  private List<TableEntry> listTables(
      NameFilter namespaces,
      NameFilter tables,
      long timeoutMilliseconds,
      Cancellation cancellation,
      boolean cancellable) {
    String[] namespaceFilter = Objects.requireNonNull(namespaces, "namespaces").toArray();
    String[] tableFilter = Objects.requireNonNull(tables, "tables").toArray();
    return List.of(
        request(
            timeoutMilliseconds,
            cancellation,
            cancellable,
            (session, milliseconds, cancel) ->
                NativeMethods.tableList(
                    session, namespaceFilter, tableFilter, milliseconds, cancel)));
  }

  /**
   * Reads the metadata of tables, with no limit on the request's time.
   *
   * @see #readTableMetadata(List, Duration, Cancellation)
   */
  public TableMetadataResult readTableMetadata(List<List<String>> tables) {
    return readTableMetadata(tables, 0, null, false);
  }

  /**
   * Reads the metadata of tables, with a cancellation and no limit on the request's time.
   *
   * @see #readTableMetadata(List, Duration, Cancellation)
   */
  public TableMetadataResult readTableMetadata(
      List<List<String>> tables, Cancellation cancellation) {
    return readTableMetadata(tables, 0, cancellation, true);
  }

  /**
   * Reads the metadata of tables.
   *
   * @see #readTableMetadata(List, Duration, Cancellation)
   */
  public TableMetadataResult readTableMetadata(List<List<String>> tables, Duration timeout) {
    return readTableMetadata(tables, timeoutMilliseconds(timeout), null, false);
  }

  /**
   * Reads the metadata of tables, with a cancellation: one record per requested table, in request
   * order, including tables that do not exist or could not be read ({@link TableRecord}).
   *
   * @param tables each table's names: its namespace's names, then its own
   * @param timeout the limit on the request, rounded up to whole milliseconds
   * @throws ConnectorException as {@link Session} describes, and of kind {@link
   *     ErrorKind#INVALID_REQUEST} for a table without names or with an empty name
   * @throws IllegalStateException if the session or the cancellation is closed
   * @throws IllegalArgumentException if the timeout is not positive
   */
  public TableMetadataResult readTableMetadata(
      List<List<String>> tables, Duration timeout, Cancellation cancellation) {
    return readTableMetadata(tables, timeoutMilliseconds(timeout), cancellation, true);
  }

  private TableMetadataResult readTableMetadata(
      List<List<String>> tables,
      long timeoutMilliseconds,
      Cancellation cancellation,
      boolean cancellable) {
    String[][] names =
        Objects.requireNonNull(tables, "tables").stream()
            .map(
                table -> {
                  String[] copy =
                      Objects.requireNonNull(table, "a table is null").toArray(new String[0]);
                  if (Arrays.asList(copy).contains(null)) {
                    throw new NullPointerException("a table name is null");
                  }
                  return copy;
                })
            .toArray(String[][]::new);
    return request(
        timeoutMilliseconds,
        cancellation,
        cancellable,
        (session, milliseconds, cancel) ->
            NativeMethods.tableMetadata(session, names, milliseconds, cancel));
  }

  /**
   * Plans one pushdown request: one complete offered region as a serialized Substrait {@code Plan}
   * ("Read request" in the connector contract, and "Building offered plans" in the adapter
   * conventions). Planning may query the Data Source. It takes no timeout and cannot be cancelled:
   * the connector contract describes a planning timeout that the library fixes, but the library
   * does not enforce one yet, so planning has no time limit.
   *
   * @return the planned or unsupported result; a planned result's {@link RemoteExecution} is the
   *     caller's to close
   * @throws ConnectorException if planning fails, leaving the native plan unchanged: {@link
   *     ErrorKind#INVALID_REQUEST} for a plan outside the contract, {@link ErrorKind#INVALID_STATE}
   *     while a read holds the session, or an error from the Data Source, such as {@link
   *     ErrorKind#TIMEOUT}
   * @throws IllegalStateException if the session is closed
   */
  public PushdownResult planPushdown(byte[] offeredPlan) {
    Objects.requireNonNull(offeredPlan, "offeredPlan");
    return handle.call(session -> NativeMethods.planPushdown(session, offeredPlan));
  }

  /**
   * Restores a remote execution from the bytes of {@link RemoteExecution#encode()}, such as in a
   * Query Engine worker that opened its own Data Source and session ("Execution in another
   * process" in the adapter conventions). Neither the library version nor the Data Source is
   * checked.
   *
   * @throws ConnectorException of kind {@link ErrorKind#INVALID_REQUEST} for bytes that cannot be
   *     restored
   * @throws IllegalStateException if the session is closed
   */
  public RemoteExecution restoreRemoteExecution(byte[] encoded) {
    Objects.requireNonNull(encoded, "encoded");
    return handle.call(
        session ->
            NativeHandle.adopt(
                NativeMethods.remoteExecutionRestore(session, encoded),
                RemoteExecution::new,
                NativeMethods::remoteExecutionFree));
  }

  /**
   * Starts a read of a remote execution with no limit on its time, into a caller-allocated {@code
   * ArrowArrayStream}, and returns its operation. A read without a timeout runs until its stream
   * ends or is released, or until {@link Operation#cancel()} stops it.
   *
   * @see #startRead(RemoteExecution, Duration, long)
   */
  public Operation startRead(RemoteExecution remoteExecution, long arrowArrayStreamAddress) {
    return read(remoteExecution, 0, arrowArrayStreamAddress);
  }

  /**
   * Starts a read of a remote execution into a caller-allocated {@code ArrowArrayStream}, and
   * returns its operation. The read is validated now and sent to the Data Source at the stream's
   * first pull ("Requests and results" in the connector contract). Every batch has the remote
   * plan's output schema.
   *
   * <p>The stream is handed over as follows:
   *
   * <ul>
   *   <li>The caller allocates the Arrow C stream interface's {@code struct ArrowArrayStream},
   *       released ({@code release} is null), and passes its address; with Arrow Java, that is
   *       {@code ArrowArrayStream.allocateNew(allocator).memoryAddress()}. The binding uses the
   *       address only during this call.
   *   <li>On return, the structure holds the read's stream, which is the caller's: its consumer
   *       pulls it from one thread at a time and releases it once, which stops the read if it was
   *       not pulled to its end. With Arrow Java, {@code Data.importArrayStream} moves it into an
   *       {@code ArrowReader}, which releases it when closed.
   *   <li>If this method throws, it leaves nothing to release: the structure stays released. A
   *       structure that holds a live stream is refused and left as it is.
   * </ul>
   *
   * <p>A pull that fails, which Arrow Java reports as an {@code IOException}, ends the stream; the
   * structured error is {@link Operation#error()}. The read is complete only when the stream ends
   * without one.
   *
   * <p>A decimal of precision up to 9 arrives as Arrow Decimal32 and up to 18 as Decimal64. Arrow
   * Java, up to at least 20.0.0, imports both into its 128-bit {@code DecimalVector}, whose
   * accessors then return wrong values without an error. Read such a column from the vector's data
   * buffer at its own width, 4 or 8 bytes per unscaled value, as the binding's README describes.
   * How decimals are carried in Arrow is to be decided in
   * scalar-labs/scalardb-analytics-connectors#96.
   *
   * @param timeout the limit on the read, rounded up to whole milliseconds; it counts from the
   *     first pull until the stream ends, so a read may be started long before it is pulled; a read
   *     that exceeds it fails with {@link ErrorKind#TIMEOUT}
   * @param arrowArrayStreamAddress the address of the caller's released {@code ArrowArrayStream}
   * @throws ConnectorException if the read cannot start: {@link ErrorKind#INVALID_STATE} while
   *     another read holds the session or once the session is unusable, {@link
   *     ErrorKind#INVALID_REQUEST} for a remote execution of another Connector or a structure that
   *     holds a stream that is not released
   * @throws IllegalStateException if the session or the remote execution is closed
   * @throws IllegalArgumentException if the timeout is not positive or the address is 0
   */
  public Operation startRead(
      RemoteExecution remoteExecution, Duration timeout, long arrowArrayStreamAddress) {
    Objects.requireNonNull(remoteExecution, "remoteExecution");
    return read(remoteExecution, timeoutMilliseconds(timeout), arrowArrayStreamAddress);
  }

  /** Starts a read; a timeout of 0 sets no limit. */
  private Operation read(
      RemoteExecution remoteExecution, long timeoutMilliseconds, long arrowArrayStreamAddress) {
    Objects.requireNonNull(remoteExecution, "remoteExecution");
    if (arrowArrayStreamAddress == 0) {
      throw new IllegalArgumentException("the ArrowArrayStream address is 0");
    }
    return handle.call(
        session ->
            remoteExecution.run(
                remote ->
                    NativeHandle.adopt(
                        NativeMethods.readStart(
                            session, remote, timeoutMilliseconds, arrowArrayStreamAddress),
                        Operation::new,
                        operation -> {
                          // The operation did not reach the caller, so neither may its stream,
                          // which is released first, as a child of the operation.
                          NativeMethods.streamRelease(arrowArrayStreamAddress);
                          NativeMethods.operationClose(operation);
                        })));
  }

  /**
   * Returns a positive request timeout in milliseconds, rounded up. The C API's 0, no limit, is
   * offered by the overloads without a timeout.
   */
  private static long timeoutMilliseconds(Duration timeout) {
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("the timeout must be positive");
    }
    return ConnectorLibrary.milliseconds(timeout);
  }

  /** A metadata request's native call. */
  @FunctionalInterface
  private interface Request<T> {
    T run(long session, long timeoutMilliseconds, long cancellation);
  }

  /**
   * Runs a metadata request on the open session, with the open cancellation if one is given; both
   * stay open until the request returns. A request that takes a cancellation requires one. A
   * timeout of 0 sets no limit.
   */
  private <T> T request(
      long milliseconds, Cancellation cancellation, boolean cancellable, Request<T> request) {
    if (cancellable) {
      Objects.requireNonNull(cancellation, "cancellation");
    }
    return handle.call(
        session ->
            cancellation == null
                ? request.run(session, milliseconds, 0)
                : cancellation.run(pointer -> request.run(session, milliseconds, pointer)));
  }

  /** Closes the session once, after the call running on it returns; later calls do nothing. */
  @Override
  public void close() {
    handle.close();
  }

  @Override
  public String toString() {
    return "Session{connector=" + connector + (handle.isClosed() ? ", closed" : "") + "}";
  }
}
