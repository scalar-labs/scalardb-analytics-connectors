package com.scalar.db.analytics.connector.spark;

import com.scalar.db.analytics.connector.DataSource;
import com.scalar.db.analytics.connector.Session;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.function.Function;

/**
 * A catalog's Data Source and its idle sessions, as the DuckDB adapter keeps them.
 *
 * <p>Each request leases a session, idle or newly opened, and runs on it alone, so a session is
 * used by one thread at a time ("Units and concurrency" in the connector contract) while requests
 * on several threads run at once, each on its own session. A session whose request threw is closed
 * rather than kept, because the connector may have left it unusable. There are as many sessions as
 * requests have run at once; the contract leaves reuse to the caller.
 *
 * <p>The lock guards only the idle sessions and the closed flag, and is never held during a call
 * to the library.
 */
final class SessionPool implements AutoCloseable {
  private final DataSource dataSource;
  private final Deque<Session> idle = new ArrayDeque<>();
  private boolean closed;

  /** Takes ownership of an open Data Source. */
  SessionPool(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * Runs one request on a session of its own.
   *
   * @throws IllegalStateException if the pool is closed
   * @throws com.scalar.db.analytics.connector.ConnectorException if a session cannot be opened, or
   *     as the request throws
   */
  <T> T call(Function<Session, T> request) {
    Session session = lease();
    T result;
    try {
      result = request.apply(session);
    } catch (RuntimeException | Error e) {
      session.close();
      throw e;
    }
    giveBack(session);
    return result;
  }

  private Session lease() {
    synchronized (this) {
      if (closed) {
        throw new IllegalStateException("the catalog is closed");
      }
      Session session = idle.pollLast();
      if (session != null) {
        return session;
      }
    }
    return dataSource.openSession();
  }

  private void giveBack(Session session) {
    synchronized (this) {
      if (!closed) {
        idle.addLast(session);
        return;
      }
    }
    session.close();
  }

  /**
   * Closes the idle sessions, then the Data Source. A session leased at that moment is closed when
   * its request returns; the library keeps it safe meanwhile. Later closes do nothing.
   */
  @Override
  public void close() {
    List<Session> sessions;
    synchronized (this) {
      if (closed) {
        return;
      }
      closed = true;
      sessions = new ArrayList<>(idle);
      idle.clear();
    }
    sessions.forEach(Session::close);
    dataSource.close();
  }
}
