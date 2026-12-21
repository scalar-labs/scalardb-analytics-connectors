package com.scalar.db.analytics.connector;

import java.util.Optional;

/**
 * One read started with {@link Session#startRead}: it owns the read's cancellation and its error
 * ("Units and concurrency" in the connector contract). Its rows come through the {@code
 * ArrowArrayStream} that the read was started into, which the caller pulls and releases; pulls do
 * not go through this class.
 *
 * <p>The operation and its stream are used from one thread at a time, except {@link #cancel()},
 * which any thread may call. {@link #close()} may also be called from another thread.
 *
 * <p>When a pull fails, the stream carries only the connector's message; {@link #error()} returns
 * the structured error, until the operation is closed.
 *
 * <p>Release the stream, then close the operation, then its session. A stream still open when its
 * operation, session, or Data Source is closed stays safe to pull and release: its next pull fails
 * with {@link ErrorKind#INVALID_STATE}. But once the session is closed, the library refuses to
 * cancel the operation ("Units and concurrency": calls on a child of a closed parent return {@code
 * invalid state}), so a pull blocked in another thread then ends only at the read's timeout, or,
 * for a read without one, when the Data Source returns. Making a close stop the read is tracked in
 * scalar-labs/scalardb-analytics-connectors#92.
 */
public final class Operation implements AutoCloseable {
  private final NativeHandle handle;

  /** Takes ownership of an open {@code operation} handle. */
  Operation(long handle) {
    this.handle = new NativeHandle("operation", handle, NativeMethods::operationClose);
  }

  /**
   * Cancels the read, from any thread: the pull in progress, including a first pull waiting for
   * the Data Source, or else the next pull, fails with {@link ErrorKind#CANCELLATION}. Cancelling
   * before the first pull sends nothing to the Data Source. It does nothing once the read ended or
   * the operation is closed or closing, and never waits for {@link #close()}.
   *
   * @throws ConnectorException if the library cannot cancel, such as {@link
   *     ErrorKind#INVALID_STATE} once the session is closed
   */
  public void cancel() {
    handle.callUnlessClosing(NativeMethods::operationCancel);
  }

  /**
   * Returns the error that ended the stream, if a pull failed: a copy of the structured error,
   * which the stream cannot carry ("Errors in the API" in the connector contract). The read is
   * complete only if its stream ended without one.
   *
   * @throws IllegalStateException if the operation is closed
   */
  public Optional<ConnectorException> error() {
    return Optional.ofNullable(handle.call(NativeMethods::operationError));
  }

  /**
   * Closes the operation once, releasing every Data Source resource it holds; later calls do
   * nothing. A read still running is cancelled first, so that a pull in progress on another thread
   * returns instead of the close waiting for it; read {@link #error()} before closing.
   */
  @Override
  public void close() {
    try {
      cancel();
    } catch (ConnectorException e) {
      // The close proceeds whatever the cancel returned: it is what releases the resources.
    }
    handle.close();
  }

  @Override
  public String toString() {
    return "Operation{" + (handle.isClosed() ? "closed" : "open") + "}";
  }
}
