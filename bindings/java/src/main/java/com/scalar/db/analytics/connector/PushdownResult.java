package com.scalar.db.analytics.connector;

import java.util.Objects;
import java.util.Optional;

/**
 * The outcome of planning one pushdown request with {@link Session#planPushdown(byte[])} ("Read
 * request" and "Functions" in the connector contract):
 *
 * <ul>
 *   <li>{@link Kind#PLANNED}: the Connector decomposed the offered plan into a remote plan, which
 *       the Data Source runs, and an optional local plan, which the Query Engine runs over the
 *       remote output ({@link Planned}).
 *   <li>{@link Kind#UNSUPPORTED}: the Connector cannot preserve the offered plan's semantics, a
 *       normal outcome that leaves the native plan unchanged ({@link Unsupported}).
 * </ul>
 *
 * <p>The library's result is converted when planning returns, so nothing of it stays behind except
 * a planned result's {@link RemoteExecution}, which the caller owns and closes.
 */
public abstract class PushdownResult {
  /** The outcome of planning. */
  public enum Kind {
    PLANNED,
    UNSUPPORTED
  }

  PushdownResult() {}

  public abstract Kind kind();

  /**
   * Called by the JNI library for a planned result; takes ownership of the open {@code
   * remote_execution} handle. A null local plan is absent.
   */
  static PushdownResult planned(byte[] remotePlan, byte[] localPlan, long remoteExecution) {
    return new Planned(remotePlan, localPlan, new RemoteExecution(remoteExecution));
  }

  /** Called by the JNI library for an unsupported result. */
  static PushdownResult unsupported(String reason) {
    return new Unsupported(reason);
  }

  /**
   * A planned result: a proposal the adapter adopts only if it can map the remote output and lower
   * the complete local plan ("Applying a planned result" in the adapter conventions).
   *
   * <p>Its {@link #remoteExecution()} is the caller's: start reads of it with {@link
   * Session#startRead}, or encode it for another process, and close it when the proposal is
   * rejected or the state that holds it is dropped. Planned results are equal only to themselves.
   */
  public static final class Planned extends PushdownResult {
    private final byte[] remotePlan;
    private final byte[] localPlan;
    private final RemoteExecution remoteExecution;

    private Planned(byte[] remotePlan, byte[] localPlan, RemoteExecution remoteExecution) {
      this.remotePlan = Objects.requireNonNull(remotePlan, "remotePlan");
      this.localPlan = localPlan;
      this.remoteExecution = remoteExecution;
    }

    @Override
    public Kind kind() {
      return Kind.PLANNED;
    }

    /** Returns a copy of the remote Substrait plan, a serialized {@code Plan}. */
    public byte[] remotePlan() {
      return remotePlan.clone();
    }

    /**
     * Returns a copy of the local Substrait plan, a serialized {@code Plan} that reads the remote
     * output through {@code ExtensionLeafRel(RemoteResult)}; absent when the pushdown is complete.
     */
    public Optional<byte[]> localPlan() {
      return Optional.ofNullable(localPlan).map(byte[]::clone);
    }

    /** Returns the remote execution, which the caller closes. */
    public RemoteExecution remoteExecution() {
      return remoteExecution;
    }

    /** Names the plans' sizes, not their content, which holds the request's literals. */
    @Override
    public String toString() {
      return "PushdownResult.Planned{remotePlan="
          + remotePlan.length
          + " bytes, localPlan="
          + (localPlan == null ? "none" : localPlan.length + " bytes")
          + ", "
          + remoteExecution
          + "}";
    }
  }

  /**
   * An unsupported result: the Connector cannot plan the offered plan.
   *
   * <p>Nothing says that the reason is free of Data Source text or the request's literals, so
   * {@link #toString()} leaves it out. Once the contract gives it the rules of an error message
   * (scalar-labs/scalardb-analytics-connectors#93), {@code toString} can include it.
   */
  public static final class Unsupported extends PushdownResult {
    private final String reason;

    Unsupported(String reason) {
      this.reason = Objects.requireNonNull(reason, "reason");
    }

    @Override
    public Kind kind() {
      return Kind.UNSUPPORTED;
    }

    /** Returns why the Connector could not plan the request. */
    public String reason() {
      return reason;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Unsupported && reason.equals(((Unsupported) other).reason);
    }

    @Override
    public int hashCode() {
      return reason.hashCode();
    }

    @Override
    public String toString() {
      return "PushdownResult.Unsupported";
    }
  }
}
