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
 * <p>Close the operations of a session before it.
 *
 * <p><b>Metadata requests.</b> {@link #listNamespaces}, {@link #listTables}, and {@link #readTableMetadata} each send one
 * request and return its whole result, converted to Java objects; nothing of the library's result
 * stays behind ("Requests and results" and "Metadata requests" in the connector contract). A
 * request that fails throws, and returns nothing of what it read before.
 *
 * <ul>
 *   <li>Each takes a timeout, which counts from the call; a request that exceeds it is stopped and
 *       throws {@link ConnectorException} of kind {@link ErrorKind#TIMEOUT}.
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
 * before closing what it uses.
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
   * Lists the namespaces whose names match a filter.
   *
   * @see #listNamespaces(NameFilter, Duration, Cancellation)
   */
  public List<NamespaceEntry> listNamespaces(NameFilter namespaces, Duration timeout) {
    return listNamespaces(namespaces, timeout, null, false);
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
    return listNamespaces(namespaces, timeout, cancellation, true);
  }

  private List<NamespaceEntry> listNamespaces(
      NameFilter namespaces, Duration timeout, Cancellation cancellation, boolean cancellable) {
    String[] filter = Objects.requireNonNull(namespaces, "namespaces").toArray();
    return List.of(
        request(
            timeout,
            cancellation,
            cancellable,
            (session, milliseconds, cancel) ->
                NativeMethods.namespaceList(session, filter, milliseconds, cancel)));
  }

  /**
   * Lists the tables of the matching namespaces whose names match a filter.
   *
   * @see #listTables(NameFilter, NameFilter, Duration, Cancellation)
   */
  public List<TableEntry> listTables(NameFilter namespaces, NameFilter tables, Duration timeout) {
    return listTables(namespaces, tables, timeout, null, false);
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
    return listTables(namespaces, tables, timeout, cancellation, true);
  }

  private List<TableEntry> listTables(
      NameFilter namespaces,
      NameFilter tables,
      Duration timeout,
      Cancellation cancellation,
      boolean cancellable) {
    String[] namespaceFilter = Objects.requireNonNull(namespaces, "namespaces").toArray();
    String[] tableFilter = Objects.requireNonNull(tables, "tables").toArray();
    return List.of(
        request(
            timeout,
            cancellation,
            cancellable,
            (session, milliseconds, cancel) ->
                NativeMethods.tableList(
                    session, namespaceFilter, tableFilter, milliseconds, cancel)));
  }

  /**
   * Reads the metadata of tables.
   *
   * @see #readTableMetadata(List, Duration, Cancellation)
   */
  public TableMetadataResult readTableMetadata(List<List<String>> tables, Duration timeout) {
    return readTableMetadata(tables, timeout, null, false);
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
    return readTableMetadata(tables, timeout, cancellation, true);
  }

  private TableMetadataResult readTableMetadata(
      List<List<String>> tables, Duration timeout, Cancellation cancellation, boolean cancellable) {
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
        timeout,
        cancellation,
        cancellable,
        (session, milliseconds, cancel) ->
            NativeMethods.tableMetadata(session, names, milliseconds, cancel));
  }

  /** A metadata request's native call. */
  @FunctionalInterface
  private interface Request<T> {
    T run(long session, long timeoutMilliseconds, long cancellation);
  }

  /**
   * Runs a metadata request on the open session, with the open cancellation if one is given; both
   * stay open until the request returns. A request that takes a cancellation requires one.
   */
  private <T> T request(
      Duration timeout, Cancellation cancellation, boolean cancellable, Request<T> request) {
    Objects.requireNonNull(timeout, "timeout");
    if (cancellable) {
      Objects.requireNonNull(cancellation, "cancellation");
    }
    // The contract has the caller specify a timeout per request ("Cancellation and timeouts"), so
    // the C API's 0, no limit, is not offered.
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("the timeout must be positive");
    }
    long milliseconds = ConnectorLibrary.milliseconds(timeout);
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
