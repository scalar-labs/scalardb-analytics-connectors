package com.scalar.db.analytics.connector;

import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;

/**
 * A C API handle owned by one Java object, which closes it once.
 *
 * <p>The C API's close functions free the handle, so no other call may be running on it then, and
 * it is never used afterwards. "Units and concurrency" in the connector contract nevertheless lets
 * a Data Source be called from several threads at once, and lets cancellation be called from any
 * thread, so a close can race a call. This guard makes that race safe: every call runs under the
 * shared side of a read-write lock, so calls still run concurrently, and the close takes the
 * exclusive side, waiting for the calls running on the handle to return. A call after the close
 * throws {@link IllegalStateException} without reaching native code.
 *
 * <p>The guard does not order children before parents: the C API already answers a call on a child
 * whose parent was closed with {@code invalid state}, without touching freed memory.
 */
final class NativeHandle {
  /** The unit the handle opens, such as {@code "data source"}, which messages name. */
  private final String unit;

  private final long pointer;
  private final LongConsumer close;
  private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

  /** Written under the exclusive lock; read without it only to describe the handle. */
  private volatile boolean closed;

  /**
   * Takes ownership of an open handle.
   *
   * @param close the C API's close function of the handle
   */
  NativeHandle(String unit, long pointer, LongConsumer close) {
    if (pointer == 0) {
      throw new IllegalArgumentException("the " + unit + " handle is null");
    }
    this.unit = unit;
    this.pointer = pointer;
    this.close = close;
  }

  /**
   * Runs a native call on the open handle; the handle stays open until the call returns.
   *
   * @throws IllegalStateException if the handle is closed
   */
  <T> T call(LongFunction<T> call) {
    ReentrantReadWriteLock.ReadLock shared = lock.readLock();
    shared.lock();
    try {
      if (closed) {
        throw new IllegalStateException("the " + unit + " is closed");
      }
      return call.apply(pointer);
    } finally {
      shared.unlock();
    }
  }

  /**
   * Closes the handle once, after the calls running on it return. Later closes do nothing.
   *
   * @throws IllegalStateException if called from inside a call on this handle, which would wait
   *     for itself
   */
  void close() {
    if (lock.getReadHoldCount() > 0) {
      throw new IllegalStateException("the " + unit + " is closed from inside a call on it");
    }
    ReentrantReadWriteLock.WriteLock exclusive = lock.writeLock();
    exclusive.lock();
    try {
      if (!closed) {
        closed = true;
        close.accept(pointer);
      }
    } finally {
      exclusive.unlock();
    }
  }

  /** Returns whether the handle is closed. */
  boolean isClosed() {
    return closed;
  }
}
