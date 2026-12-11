package com.scalar.db.analytics.connector;

/**
 * An opened Data Source: one registered Data Source's connection settings and credentials, from
 * which sessions are opened. Opened with {@link ConnectorLibrary#openDataSource}.
 *
 * <p>As "Units and concurrency" in the connector contract allows, a Data Source may be used from
 * several threads at once, including opening sessions concurrently, one per thread. {@link
 * #close()} waits for the calls running on it to return; calls after it throw {@link
 * IllegalStateException}.
 *
 * <p>Close the sessions of a Data Source before it. A session still open afterwards remains safe
 * to close, and its calls throw {@link ConnectorException} of kind {@link ErrorKind#INVALID_STATE}.
 *
 * <p>The connection options are not kept here: {@link #toString()} names only the Connector.
 */
public final class DataSource implements AutoCloseable {
  private final String connector;
  private final NativeHandle handle;

  /** Takes ownership of an open {@code data_source} handle. */
  DataSource(String connector, long handle) {
    this.connector = connector;
    this.handle = new NativeHandle("data source", handle, NativeMethods::dataSourceClose);
  }

  /** Returns the name of the Connector the Data Source was opened with. */
  public String connector() {
    return connector;
  }

  /**
   * Opens a session: one connection to the Data Source.
   *
   * @throws IllegalStateException if the Data Source is closed
   * @throws ConnectorException if the session cannot be opened, such as {@link
   *     ErrorKind#INVALID_STATE} after the library was shut down
   */
  public Session openSession() {
    return handle.call(
        pointer ->
            NativeHandle.adopt(
                NativeMethods.sessionOpen(pointer),
                session -> new Session(connector, session),
                NativeMethods::sessionClose));
  }

  /**
   * Closes the Data Source once, after the calls running on it return; later calls do nothing. The
   * connector erases its credentials once its sessions are closed too.
   */
  @Override
  public void close() {
    handle.close();
  }

  @Override
  public String toString() {
    return "DataSource{connector=" + connector + (handle.isClosed() ? ", closed" : "") + "}";
  }
}
