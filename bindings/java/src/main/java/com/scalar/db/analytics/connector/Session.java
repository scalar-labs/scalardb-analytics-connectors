package com.scalar.db.analytics.connector;

/**
 * A session: one connection to a Data Source, running at most one request at a time. Opened with
 * {@link DataSource#openSession()}; open as many as the concurrent requests needed.
 *
 * <p>As "Units and concurrency" in the connector contract requires, a session is used from one
 * thread at a time. {@link #close()} may still be called from another thread: it waits for the call
 * running on the session to return, and calls after it throw {@link IllegalStateException}.
 *
 * <p>Close the operations of a session before it.
 */
public final class Session implements AutoCloseable {
  private final String connector;
  private final NativeHandle handle;

  /** Takes ownership of an open {@code session} handle. */
  Session(String connector, long handle) {
    this.connector = connector;
    this.handle = new NativeHandle("session", handle, NativeMethods::sessionClose);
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
