package com.scalar.db.analytics.connector;

import java.util.function.LongFunction;

/**
 * A means of cancelling metadata requests from any thread ("Cancellation and timeouts" in the
 * connector contract). Created with {@link ConnectorLibrary#createCancellation()} and passed to the
 * requests of {@link Session}.
 *
 * <p>{@link #cancel()} stops every request running with it, and every later request given it
 * returns {@link ErrorKind#CANCELLATION} before anything is sent to the source. It is never reset:
 * to cancel requests one at a time, create one per request. One cancellation may be given to
 * requests on several sessions.
 *
 * <p>{@link #close()} frees it once no request runs with it, waiting for running requests to
 * return; cancel them first so that the wait is short. A request given it after the close throws
 * {@link IllegalStateException}.
 */
public final class Cancellation implements AutoCloseable {
  private final NativeHandle handle;

  /** Takes ownership of an open {@code cancellation} handle. */
  Cancellation(long handle) {
    this.handle = new NativeHandle("cancellation", handle, NativeMethods::cancellationFree);
  }

  /**
   * Cancels every request running with this cancellation and every later one, from any thread.
   *
   * <p>It never waits for {@link #close()}, which itself waits for the requests that this cancel
   * stops, and does nothing once the cancellation is closed or closing: no request can run with it
   * then.
   *
   * @throws ConnectorException if the library cannot cancel
   */
  public void cancel() {
    handle.callUnlessClosing(NativeMethods::cancellationCancel);
  }

  /** Runs a request given this cancellation, which stays open until the request returns. */
  <T> T run(LongFunction<T> request) {
    return handle.call(request);
  }

  /**
   * Frees the cancellation once, after the requests running with it return; later closes do
   * nothing.
   */
  @Override
  public void close() {
    handle.close();
  }

  @Override
  public String toString() {
    return "Cancellation{" + (handle.isClosed() ? "closed" : "open") + "}";
  }
}
