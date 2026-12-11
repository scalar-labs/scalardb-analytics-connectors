package com.scalar.db.analytics.connector;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pushdown planning and remote executions against the test Connector, in a JVM of its own. Reads
 * of what is planned here are in {@link ReadTest}.
 */
class PushdownTest {
  private static final ConnectorLibrary LIBRARY =
      ConnectorLibrary.load(Paths.get(System.getProperty("connector.library")));

  private static DataSource dataSource;

  @BeforeAll
  static void open() {
    LIBRARY.initialize(LibrarySettings.builder().build());
    dataSource = LIBRARY.openDataSource("test", Map.of("label", "java-pushdown"));
  }

  @AfterAll
  static void close() {
    dataSource.close();
  }

  private static PushdownResult.Planned planned(PushdownResult result) {
    assertEquals(PushdownResult.Kind.PLANNED, result.kind());
    return (PushdownResult.Planned) result;
  }

  /** The relation under a plan's root. */
  private static Rel root(byte[] plan) throws Exception {
    Plan decoded = Plan.parseFrom(plan);
    assertEquals(1, decoded.getRelationsCount());
    return decoded.getRelations(0).getRoot().getInput();
  }

  @Test
  void aReadIsPushedDownCompletely() throws Exception {
    try (Session session = dataSource.openSession()) {
      PushdownResult.Planned result =
          planned(session.planPushdown(OfferedPlans.read("batches", "2")));
      try (RemoteExecution remoteExecution = result.remoteExecution()) {
        Rel remote = root(result.remotePlan());
        assertEquals(List.of("batches", "2"), remote.getRead().getNamedTable().getNamesList());
        assertFalse(result.localPlan().isPresent());
        assertEquals("RemoteExecution{open}", remoteExecution.toString());
        assertEquals(
            "PushdownResult.Planned{remotePlan="
                + result.remotePlan().length
                + " bytes, localPlan=none, RemoteExecution{open}}",
            result.toString());
      }
      assertEquals("RemoteExecution{closed}", result.remoteExecution().toString());
    }
  }

  @Test
  void aProjectionIsLeftToALocalPlanOverTheRemoteResult() throws Exception {
    try (Session session = dataSource.openSession()) {
      PushdownResult.Planned result =
          planned(session.planPushdown(OfferedPlans.readAndProject("batches", "2")));
      try (RemoteExecution remoteExecution = result.remoteExecution()) {
        assertEquals("RemoteExecution{open}", remoteExecution.toString());
        assertTrue(root(result.remotePlan()).hasRead());
        Rel local = root(result.localPlan().orElseThrow());
        assertTrue(local.hasProject());
        assertTrue(local.getProject().getInput().hasExtensionLeaf());
        assertTrue(result.toString().contains("localPlan=" + result.localPlan().get().length));
      }
    }
  }

  @Test
  void thePlansAreCopies() {
    try (Session session = dataSource.openSession()) {
      PushdownResult.Planned result =
          planned(session.planPushdown(OfferedPlans.readAndProject("batches", "1")));
      try (RemoteExecution remoteExecution = result.remoteExecution()) {
        assertEquals("RemoteExecution{open}", remoteExecution.toString());
        byte[] remotePlan = result.remotePlan();
        byte[] localPlan = result.localPlan().orElseThrow();
        remotePlan[0] ^= 1;
        localPlan[0] ^= 1;
        assertNotEquals(remotePlan[0], result.remotePlan()[0]);
        assertNotEquals(localPlan[0], result.localPlan().orElseThrow()[0]);
      }
    }
  }

  @Test
  void aTableTheConnectorDoesNotKnowIsUnsupported() {
    try (Session session = dataSource.openSession()) {
      PushdownResult result = session.planPushdown(OfferedPlans.read("test", "unknown"));
      assertEquals(PushdownResult.Kind.UNSUPPORTED, result.kind());
      assertEquals(
          "the test connector does not know this table",
          ((PushdownResult.Unsupported) result).reason());
      // The reason is not known to be free of Data Source text.
      assertEquals("PushdownResult.Unsupported", result.toString());
      assertEquals(new PushdownResult.Unsupported("the test connector does not know this table"), result);
      // Unsupported is a normal outcome: the session plans again.
      planned(session.planPushdown(OfferedPlans.read("batches", "1"))).remoteExecution().close();
    }
  }

  @Test
  void planningErrorsAreThrown() {
    try (Session session = dataSource.openSession()) {
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> session.planPushdown("not a plan".getBytes(StandardCharsets.UTF_8)));
      assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
      error =
          assertThrows(
              ConnectorException.class,
              () -> session.planPushdown(OfferedPlans.read("test", "break-connection-planning")));
      assertEquals(ErrorKind.CONNECTION, error.kind());
      assertTrue(error.isRetryable());
      assertEquals("the test connection broke while planning", error.getMessage());
    }
    try (Session session = dataSource.openSession()) {
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> session.planPushdown(OfferedPlans.read("test", "panic-planning")));
      assertEquals(ErrorKind.INTERNAL, error.kind());
      // A panic leaves the session unusable ("Cancellation and timeouts").
      error =
          assertThrows(
              ConnectorException.class,
              () -> session.planPushdown(OfferedPlans.read("batches", "1")));
      assertEquals(ErrorKind.INVALID_STATE, error.kind());
    }
  }

  @Test
  void aRemoteExecutionIsEncodedAndRestoredOnAnotherDataSource() {
    byte[] encoded;
    try (Session session = dataSource.openSession();
        RemoteExecution remoteExecution =
            planned(session.planPushdown(OfferedPlans.read("batches", "3"))).remoteExecution()) {
      encoded = remoteExecution.encode();
      assertTrue(encoded.length > 0);
      assertArrayEquals(encoded, remoteExecution.encode());
    }
    // As in another process, which opens a Data Source and a session of its own.
    try (DataSource other = LIBRARY.openDataSource("test", Map.of("label", "java-restore"));
        Session session = other.openSession();
        RemoteExecution restored = session.restoreRemoteExecution(encoded)) {
      assertArrayEquals(encoded, restored.encode());
    }
  }

  @Test
  void bytesThatAreNotARemoteExecutionAreRefused() {
    try (Session session = dataSource.openSession()) {
      ConnectorException error =
          assertThrows(
              ConnectorException.class,
              () -> session.restoreRemoteExecution("no".getBytes(StandardCharsets.UTF_8)));
      assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
    }
  }

  @Test
  void closedHandlesAreRefusedInJava() {
    Session session = dataSource.openSession();
    RemoteExecution remoteExecution =
        planned(session.planPushdown(OfferedPlans.read("batches", "1"))).remoteExecution();
    byte[] encoded = remoteExecution.encode();
    remoteExecution.close();
    remoteExecution.close();
    assertThrows(IllegalStateException.class, remoteExecution::encode);
    assertThrows(
        IllegalStateException.class,
        () -> session.startRead(remoteExecution, java.time.Duration.ofSeconds(1), 8));

    session.close();
    assertThrows(
        IllegalStateException.class, () -> session.planPushdown(OfferedPlans.read("batches", "1")));
    assertThrows(IllegalStateException.class, () -> session.restoreRemoteExecution(encoded));
    assertThrows(NullPointerException.class, () -> session.planPushdown(null));
  }

  @Test
  void aRemoteExecutionOutlivesItsSessionAndDataSource() {
    byte[] encoded;
    RemoteExecution remoteExecution;
    try (DataSource other = LIBRARY.openDataSource("test", Map.of("label", "java-outlive"));
        Session session = other.openSession()) {
      remoteExecution = planned(session.planPushdown(OfferedPlans.read("batches", "1"))).remoteExecution();
    }
    try (remoteExecution) {
      encoded = remoteExecution.encode();
    }
    try (Session session = dataSource.openSession();
        RemoteExecution restored = session.restoreRemoteExecution(encoded)) {
      assertEquals("RemoteExecution{open}", restored.toString());
    }
  }
}
