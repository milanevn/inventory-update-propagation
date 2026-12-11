package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end gRPC + PostgreSQL integration tests for {@code NodeService.Promote}: preconditions,
 * per-node epoch allocation ({@code epoch mod 4}), {@code EPOCH_START} persistence and role switch.
 * Covers T13, T14, T15 and T24.
 */
class PromoteIT extends AbstractNodeIT {

    private static final Instant PROMOTE_TIME = Instant.parse("2026-12-01T08:15:00Z");
    private static final Map<String, PeerStatus> PEERS = new ConcurrentHashMap<>();

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    @TestBean(methodName = "stubPeerClient")
    PeerStatusClient peerStatusClient;

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;

    static Clock simulatedClock() {
        return new MutableClock(PROMOTE_TIME, ZoneOffset.UTC);
    }

    static PeerStatusClient stubPeerClient() {
        return id -> Optional.ofNullable(PEERS.get(id));
    }

    @BeforeEach @AfterEach void resetState() {
        PEERS.clear();
        ((MutableClock) clock).setInstant(PROMOTE_TIME);
        for (String table : List.of("processed_requests", "operation_log", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    @Test void promotesReadyReplicaWithPerNodeEpochAndRecordsEpochStart() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 4, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S2", new PeerStatus("S2", "REPLICA", 1, 0, 4, "READY"));

        PromoteReply reply = promote(1);

        assertEquals("S1", reply.getNodeId());
        assertEquals(5L, reply.getNewEpoch());
        assertEquals(5L, reply.getStartSeq());
        assertEquals("S2", reply.getS4SourceNodeId());

        NodeState state = nodeState.read();
        assertEquals("PRIMARY", state.role());
        assertEquals(5L, state.epoch());
        assertEquals(5L, state.lastIssuedSeq());
        assertEquals(5L, state.lastAppliedSeq());
        assertEquals("READY", state.status());

        Map<String, Object> logRow = jdbc.queryForMap(
                "SELECT epoch, seq, operation_type, request_id FROM operation_log");
        assertEquals(5L, logRow.get("epoch"));
        assertEquals(5L, logRow.get("seq"));
        assertEquals("EPOCH_START", logRow.get("operation_type"));
        assertNull(logRow.get("request_id"));
        assertEquals(PROMOTE_TIME, jdbc.queryForObject("SELECT committed_at FROM operation_log", OffsetDateTime.class)
                .toInstant());
        assertTrue(jdbc.queryForObject(
                "SELECT payload = CAST('{\"primaryNodeId\":\"S1\",\"s4SourceNodeId\":\"S2\"}' AS jsonb) FROM operation_log",
                Boolean.class));

        Map<String, Object> history = jdbc.queryForMap(
                "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history");
        assertEquals(5L, history.get("epoch"));
        assertEquals(5L, history.get("start_seq"));
        assertEquals("S1", history.get("node_id"));
        assertEquals("S2", history.get("s4_source_node"));

        NodeStatusReply status = getStatus();
        assertEquals("PRIMARY", status.getRole());
        assertEquals(5L, status.getEpoch());
        assertEquals(5L, status.getLastIssuedSeq());
        assertEquals(5L, status.getLastAppliedSeq());
    }

    /** Decision 20, scenario A: the old primary is QUARANTINED, so it no longer blocks promote. */
    @Test void promotesWhenOldPrimaryAnswersButIsQuarantined() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 4, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S2", new PeerStatus("S2", "PRIMARY", 2, 4, 4, "QUARANTINED"));
        PEERS.put("S3", new PeerStatus("S3", "REPLICA", 1, 0, 4, "READY"));

        PromoteReply reply = promote(1);

        assertEquals("S1", reply.getNodeId());
        assertTrue(reply.getNewEpoch() > 2);
        assertEquals("PRIMARY", nodeState.read().role());
    }

    /** Decision 20, scenario B: a READY primary at the highest epoch still blocks promote. */
    @Test void rejectsPromoteWhileServingPrimaryIsReady() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 4, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S2", new PeerStatus("S2", "PRIMARY", 2, 4, 4, "READY"));

        assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(1));
        assertEquals("REPLICA", nodeState.read().role());
    }

    /** Decision 20, scenario C: calling Promote directly on a node that is behind a READY peer is refused. */
    @Test void rejectsPromoteWhenReadyPeerIsAhead() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 4, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S3", new PeerStatus("S3", "REPLICA", 1, 0, 9, "READY"));

        assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(1));
        assertEquals("REPLICA", nodeState.read().role());
    }

    /** Decision 20, scenario D: a stale READY primary at a lower epoch does not block the newer node. */
    @Test void promotesWhenReadyPrimaryHasLowerEpochThanAnotherAnsweringNode() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 6, last_issued_seq = 0, last_applied_seq = 8, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S2", new PeerStatus("S2", "PRIMARY", 2, 4, 4, "READY"));

        PromoteReply reply = promote(6);

        assertTrue(reply.getNewEpoch() > 6);
    }

    /** Decision 20: a READY peer ahead by epoch (not only by seq) also refuses the candidate. */
    @Test void rejectsPromoteWhenReadyPeerIsAheadByEpoch() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 7, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S3", new PeerStatus("S3", "REPLICA", 6, 0, 3, "READY"));

        assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(1));
        assertEquals("REPLICA", nodeState.read().role());
    }

    /** Decision 20: a READY peer with exactly the same (epoch, seq) is not ahead; the tie goes to the candidate. */
    @Test void promotesWhenReadyPeerHasSameEpochAndSeq() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 4, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S3", new PeerStatus("S3", "REPLICA", 1, 0, 4, "READY"));

        assertEquals("S1", promote(1).getNodeId());
    }

    /**
     * T24: concurrent requests with the same expected epoch yield one successful promotion and one durable
     * EPOCH_START. The losing request may be rejected for its now-stale expected_epoch, so this test does not
     * isolate the node_state lock as the reason for that rejection.
     */
    @Test void concurrentAndRepeatedPromoteRequestsCommitOnlyOneEpoch() throws Exception {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, status = 'READY' WHERE singleton = TRUE");
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            Future<Status.Code> first = executor.submit(() -> concurrentPromote(ready, start));
            Future<Status.Code> second = executor.submit(() -> concurrentPromote(ready, start));
            assertTrue(ready.await(3, TimeUnit.SECONDS), "both requests should be ready before release");
            start.countDown();

            List<Status.Code> outcomes = List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertEquals(1, outcomes.stream().filter(code -> code == Status.Code.OK).count());
            assertEquals(1, outcomes.stream().filter(code -> code == Status.Code.FAILED_PRECONDITION).count());
            assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(1));
            assertEquals("PRIMARY", nodeState.read().role());
            assertEquals(5L, nodeState.read().epoch());
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM epoch_history", Integer.class));
        } finally {
            start.countDown();
        }
    }

    private Status.Code concurrentPromote(CountDownLatch ready, CountDownLatch start) throws Exception {
        ready.countDown();
        if (!start.await(3, TimeUnit.SECONDS)) {
            throw new IllegalStateException("concurrent Promote start timed out");
        }
        try {
            promote(1);
            return Status.Code.OK;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        }
    }

    @Test void avoidsHigherEpochReportedByReachablePeerAndFallsBackS4SourceToSelf() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 7, "
                + "status = 'READY' WHERE singleton = TRUE");
        PEERS.put("S3", new PeerStatus("S3", "REPLICA", 6, 0, 7, "RESTORING"));

        PromoteReply reply = promote(1);

        assertEquals(9L, reply.getNewEpoch());
        assertEquals(8L, reply.getStartSeq());
        assertEquals("S1", reply.getS4SourceNodeId());
    }

    @Test void rejectsExpectedEpochMismatchNonReplicaActivePrimaryAndUnreadyNode() {
        // Already PRIMARY -> FAILED_PRECONDITION
        assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(1));

        // Wrong expected_epoch -> FAILED_PRECONDITION
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 2, status = 'READY' WHERE singleton = TRUE");
        assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(1));

        // Active primary reachable at current epoch -> FAILED_PRECONDITION
        PEERS.put("S2", new PeerStatus("S2", "PRIMARY", 2, 10, 10, "READY"));
        assertGrpcCode(Status.Code.FAILED_PRECONDITION, () -> promote(2));
        PEERS.clear();

        // QUARANTINED / RESTORING -> UNAVAILABLE
        jdbc.update("UPDATE node_state SET status = 'QUARANTINED' WHERE singleton = TRUE");
        assertGrpcCode(Status.Code.UNAVAILABLE, () -> promote(2));

        jdbc.update("UPDATE node_state SET status = 'RESTORING' WHERE singleton = TRUE");
        assertGrpcCode(Status.Code.UNAVAILABLE, () -> promote(2));

        NodeState unchanged = nodeState.read();
        assertEquals("REPLICA", unchanged.role());
        assertEquals(2L, unchanged.epoch());
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
    }

    private PromoteReply promote(long expectedEpoch) throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        try {
            return NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .promote(PromoteRequest.newBuilder().setExpectedEpoch(expectedEpoch).build());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    private NodeStatusReply getStatus() throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        try {
            return NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @FunctionalInterface
    private interface GrpcCall {
        void run() throws Exception;
    }

    private static void assertGrpcCode(Status.Code expected, GrpcCall call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call::run);
        assertEquals(expected, error.getStatus().getCode(), error::getMessage);
    }
}
