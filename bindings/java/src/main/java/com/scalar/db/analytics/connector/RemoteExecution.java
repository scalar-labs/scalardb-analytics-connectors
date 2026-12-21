package com.scalar.db.analytics.connector;

import java.util.function.LongFunction;

/**
 * The part of a planned pushdown that a read executes: the Connector's query and its output schema
 * ("Read request" in the connector contract). It comes from {@link
 * PushdownResult.Planned#remoteExecution()}, or from {@link Session#restoreRemoteExecution(byte[])}
 * in another process, and is independent of the result and the session that made it.
 *
 * <p>Read it with {@link Session#startRead} on any session of a Data Source of the Connector that
 * planned it, as often as needed. To carry it to another process, such as a Query Engine's worker,
 * {@link #encode()} it; the bytes contain no credentials and are valid only for the same library
 * version.
 *
 * <p>Neither the connector contract nor the C header lets several threads use one remote execution
 * at once, so it is used from one thread at a time, until they do
 * (scalar-labs/scalardb-analytics-connectors#94). {@link #close()} may still be called from
 * another thread: it waits for the call running on it, and calls after it throw {@link
 * IllegalStateException}. A read already started is not affected by the close.
 */
public final class RemoteExecution implements AutoCloseable {
  private final NativeHandle handle;

  /** Takes ownership of an open {@code remote_execution} handle. */
  RemoteExecution(long handle) {
    this.handle =
        new NativeHandle("remote execution", handle, NativeMethods::remoteExecutionFree);
  }

  /**
   * Encodes the remote execution as opaque bytes for {@link Session#restoreRemoteExecution(byte[])}
   * in another process.
   *
   * @throws IllegalStateException if the remote execution is closed
   * @throws ConnectorException if the library cannot encode it
   */
  public byte[] encode() {
    return handle.call(NativeMethods::remoteExecutionEncode);
  }

  /** Runs a call given this remote execution, which stays open until the call returns. */
  <T> T run(LongFunction<T> call) {
    return handle.call(call);
  }

  /** Frees the remote execution once, after the call running on it returns; later calls do nothing. */
  @Override
  public void close() {
    handle.close();
  }

  @Override
  public String toString() {
    return "RemoteExecution{" + (handle.isClosed() ? "closed" : "open") + "}";
  }
}
