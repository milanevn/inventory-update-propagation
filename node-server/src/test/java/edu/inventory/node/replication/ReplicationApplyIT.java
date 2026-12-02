package edu.inventory.node.replication;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.ReplicationEvent;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload;
import edu.inventory.node.core.EventPayload.EpochStarted;
import edu.inventory.node.core.EventPayload.PolicyChanged;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.EventPayload.StockOut;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for {@code ReplicationService.ApplyEvents} over gRPC against PostgreSQL.
 * Covers T03 (single-node replica apply), T06 (duplicate seq / event_id and conflict), T07 (gap
 * detection and subsequent catch-up), and T28 (mixed overlapping batch).
 */
@Import(ReplicationApplyIT.CommitSignals.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReplicationApplyIT extends AbstractNodeIT {

    private static final Instant START_TIME = Instant.parse("2026-12-01T10:00:00Z");

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;
    @Autowired EventCodec codec;
    @Autowired CommitSignals signals;
    @Autowired ReplicationApplyService applyService;

    private ManagedChannel channel;
    private ReplicationServiceGrpc.ReplicationServiceBlockingStub stub;
    private InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub;

    static Clock simulatedClock() {
        return new MutableClock(START_TIME, ZoneOffset.UTC);
    }

    @BeforeAll void openChannel() {
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        stub = ReplicationServiceGrpc.newBlockingStub(channel);
        inventoryStub = InventoryServiceGrpc.newBlockingStub(channel);
    }

    @AfterAll void closeChannel() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @BeforeEach @AfterEach void resetReplicaState() {
        ((MutableClock) clock).setInstant(START_TIME);
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory",
                "products", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
        signals.seqs.clear();
    }

    /**
     * T03 (single-node replica side): applies contiguous events of all types in order, records
     * committed_at from the replica's Clock, and stores processed_requests for post-promote dedup (T23).
     */
    @Test void appliesContiguousBatchOfAllEventTypesAndUsesReplicaClock() {
        MutableClock simulated = (MutableClock) clock;
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Keyboard", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 20, "IN-1-2"));
        EventEnvelope e3 = envelope(1, 3, new StockOut("P-01", 7, "OUT-1-3"));
        EventEnvelope e4 = envelope(1, 4, new PolicyChanged(PolicyParameter.DELAY_SECONDS, 12, 2));
        EventEnvelope e5 = envelope(2, 5, new EpochStarted("S2", "S2"));

        simulated.advance(Duration.ofSeconds(15));
        ApplyReply reply = applyBatch("S2", 2, List.of(e1, e2, e3, e4, e5));

        assertEquals(ApplyCode.APPLIED, reply.getResult());
        assertEquals(2L, reply.getEpoch());
        assertEquals(5L, reply.getLastAppliedSeq());

        NodeState state = nodeState.read();
        assertEquals("REPLICA", state.role());
        assertEquals(2L, state.epoch());
        assertEquals(0L, state.lastIssuedSeq());
        assertEquals(5L, state.lastAppliedSeq());
        assertEquals("READY", state.status());

        assertEquals(13L, stock("P-01"));
        assertEquals(12, jdbc.queryForObject("SELECT delay_seconds FROM replication_policy", Integer.class));
        assertEquals(2L, jdbc.queryForObject("SELECT config_version FROM replication_policy", Long.class));
        Map<String, Object> epochRow = jdbc.queryForMap(
                "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history");
        assertEquals(2L, epochRow.get("epoch"));
        assertEquals(5L, epochRow.get("start_seq"));
        assertEquals("S2", epochRow.get("node_id"));
        assertEquals("S2", epochRow.get("s4_source_node"));

        Instant expectedCommittedAt = START_TIME.plusSeconds(15);
        assertEquals(expectedCommittedAt, jdbc.queryForObject(
                "SELECT committed_at FROM operation_log WHERE seq = 3", OffsetDateTime.class).toInstant());
        assertEquals(4L, jdbc.queryForObject("SELECT count(*) FROM processed_requests", Long.class));
        assertTrue(jdbc.queryForObject(
                "SELECT request_payload = CAST(? AS jsonb) FROM processed_requests WHERE request_id = ?",
                Boolean.class, codec.requestPayload(e3), e3.requestId()));
        assertEquals(List.of(5L), signals.seqs);

        InventoryReply read = inventoryStub.withDeadlineAfter(5, TimeUnit.SECONDS)
                .getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build());
        assertEquals(13L, read.getQuantity());
        assertEquals("S1", read.getNodeId());
        assertEquals(2L, read.getEpoch());
        assertEquals(5L, read.getLastAppliedSeq());
    }

    /** T06: resending already-applied events with identical content returns DUPLICATE without double-applying. */
    @Test void duplicateBatchWithSameContentReturnsDuplicateWithoutDoubleApplying() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Mouse", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 10, "IN-1-2"));

        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1, e2)).getResult());
        signals.seqs.clear();

        ApplyReply dup = applyBatch("S1", 1, List.of(e1, e2));

        assertEquals(ApplyCode.DUPLICATE, dup.getResult());
        assertEquals(1L, dup.getEpoch());
        assertEquals(2L, dup.getLastAppliedSeq());
        assertEquals(10L, stock("P-01"));
        assertEquals("READY", nodeState.read().status());
        assertEquals(List.of(), signals.seqs);
    }

    /** T06: receiving the same seq with different content returns CONFLICT and quarantines the node. */
    @Test void sameSeqWithDifferentContentReturnsConflictAndQuarantinesNode() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Mouse", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 10, "IN-1-2"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1, e2)).getResult());

        EventEnvelope conflicting = codec.envelope(e2.eventId(), 1, 2, e2.requestId(),
                new StockIn("P-01", 99, "IN-1-2"));

        ApplyReply reply = applyBatch("S1", 1, List.of(conflicting));

        assertEquals(ApplyCode.CONFLICT, reply.getResult());
        assertEquals(2L, reply.getLastAppliedSeq());
        assertEquals(10L, stock("P-01"));
        assertEquals("QUARANTINED", nodeState.read().status());

        StatusRuntimeException blocked = assertThrows(StatusRuntimeException.class,
                () -> applyBatch("S1", 1, List.of(envelope(1, 3, new StockIn("P-01", 1, "IN-1-3")))));
        assertEquals(Status.Code.UNAVAILABLE, blocked.getStatus().getCode());
    }

    /** T06: receiving an existing event_id at a new seq returns CONFLICT and quarantines the node. */
    @Test void duplicateEventIdAtDifferentSeqReturnsConflictAndQuarantinesNode() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Mouse", "pcs"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1)).getResult());

        EventEnvelope reusedEventId = codec.envelope(e1.eventId(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 5, "IN-1-2"));

        ApplyReply reply = applyBatch("S1", 1, List.of(reusedEventId));

        assertEquals(ApplyCode.CONFLICT, reply.getResult());
        assertEquals(1L, reply.getLastAppliedSeq());
        assertEquals(0L, stock("P-01"));
        assertEquals(1L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals("QUARANTINED", nodeState.read().status());
    }

    /** T07: receiving seq 5 when last_applied_seq is 3 returns GAP_DETECTED; sending 4..5 then catches up. */
    @Test void gapDetectedLeavesStateUnchangedUntilMissingEventsArrive() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Monitor", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope e3 = envelope(1, 3, new StockIn("P-01", 5, "IN-1-3"));
        EventEnvelope e4 = envelope(1, 4, new StockIn("P-01", 4, "IN-1-4"));
        EventEnvelope e5 = envelope(1, 5, new StockOut("P-01", 2, "OUT-1-5"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1, e2, e3)).getResult());

        ApplyReply gap = applyBatch("S1", 1, List.of(e5));

        assertEquals(ApplyCode.GAP_DETECTED, gap.getResult());
        assertEquals(1L, gap.getEpoch());
        assertEquals(3L, gap.getLastAppliedSeq());
        assertEquals(15L, stock("P-01"));
        assertEquals("READY", nodeState.read().status());

        ApplyReply catchUp = applyBatch("S1", 1, List.of(e4, e5));

        assertEquals(ApplyCode.APPLIED, catchUp.getResult());
        assertEquals(5L, catchUp.getLastAppliedSeq());
        assertEquals(17L, stock("P-01"));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L),
                jdbc.queryForList("SELECT seq FROM operation_log ORDER BY seq", Long.class));
    }

    /** T28: mixed batch 3..7 on replica at seq 5 skips matching 3..5 and applies only 6..7. */
    @Test void mixedOverlappingBatchSkipsMatchingPrefixAndAppliesNewTail() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Desk", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope e3 = envelope(1, 3, new StockIn("P-01", 2, "IN-1-3"));
        EventEnvelope e4 = envelope(1, 4, new StockIn("P-01", 3, "IN-1-4"));
        EventEnvelope e5 = envelope(1, 5, new StockOut("P-01", 1, "OUT-1-5"));
        EventEnvelope e6 = envelope(1, 6, new StockIn("P-01", 6, "IN-1-6"));
        EventEnvelope e7 = envelope(1, 7, new StockOut("P-01", 4, "OUT-1-7"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1, e2, e3, e4, e5)).getResult());

        ApplyReply reply = applyBatch("S1", 1, List.of(e3, e4, e5, e6, e7));

        assertEquals(ApplyCode.APPLIED, reply.getResult());
        assertEquals(7L, reply.getLastAppliedSeq());
        assertEquals(16L, stock("P-01")); // 10 + 2 + 3 - 1 + 6 - 4
        assertEquals("READY", nodeState.read().status());
        assertEquals(7L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
    }

    /** T28: mixed batch 3..7 where seq 4 differs returns CONFLICT, applies nothing from 6..7, and quarantines. */
    @Test void mixedOverlappingBatchWithConflictingPrefixAppliesNothingAndQuarantines() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Desk", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope e3 = envelope(1, 3, new StockIn("P-01", 2, "IN-1-3"));
        EventEnvelope e4 = envelope(1, 4, new StockIn("P-01", 3, "IN-1-4"));
        EventEnvelope e5 = envelope(1, 5, new StockOut("P-01", 1, "OUT-1-5"));
        EventEnvelope e4Different = envelope(1, 4, new StockIn("P-01", 30, "IN-1-4"));
        EventEnvelope e6 = envelope(1, 6, new StockIn("P-01", 6, "IN-1-6"));
        EventEnvelope e7 = envelope(1, 7, new StockOut("P-01", 4, "OUT-1-7"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1, e2, e3, e4, e5)).getResult());

        ApplyReply reply = applyBatch("S1", 1, List.of(e3, e4Different, e5, e6, e7));

        assertEquals(ApplyCode.CONFLICT, reply.getResult());
        assertEquals(5L, reply.getLastAppliedSeq());
        assertEquals(14L, stock("P-01")); // 10 + 2 + 3 - 1, untouched
        assertEquals(5L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals("QUARANTINED", nodeState.read().status());
    }

    @Test void staleSenderEpochIsRejectedAndNewerEpochIsRecordedEvenOnGap() {
        jdbc.update("UPDATE node_state SET epoch = 2 WHERE singleton = TRUE");

        ApplyReply stale = applyBatch("S1", 1, List.of(envelope(1, 1, new ProductCreated("P-01", "Chair", "pcs"))));

        assertEquals(ApplyCode.STALE_EPOCH, stale.getResult());
        assertEquals(2L, stale.getEpoch());
        assertEquals(0L, stale.getLastAppliedSeq());
        assertEquals(0L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));

        ApplyReply gapWithNewerEpoch = applyBatch("S3", 3, List.of(envelope(1, 2, new StockIn("P-01", 5, "IN-1-2"))));

        assertEquals(ApplyCode.GAP_DETECTED, gapWithNewerEpoch.getResult());
        assertEquals(3L, gapWithNewerEpoch.getEpoch());
        assertEquals(0L, gapWithNewerEpoch.getLastAppliedSeq());
        assertEquals(3L, nodeState.read().epoch());
        assertEquals("READY", nodeState.read().status());

        ApplyReply staleAfterAdvance = applyBatch("S2", 2,
                List.of(envelope(1, 1, new ProductCreated("P-01", "Chair", "pcs"))));
        assertEquals(ApplyCode.STALE_EPOCH, staleAfterAdvance.getResult());
        assertEquals(3L, staleAfterAdvance.getEpoch());
    }

    @Test void rejectsWhenNodeIsRestoringOrPrimary() {
        jdbc.update("UPDATE node_state SET status = 'RESTORING' WHERE singleton = TRUE");
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Lamp", "pcs"));

        StatusRuntimeException restoring = assertThrows(StatusRuntimeException.class,
                () -> applyBatch("S1", 1, List.of(e1)));
        assertEquals(Status.Code.UNAVAILABLE, restoring.getStatus().getCode());

        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 2, status = 'READY' WHERE singleton = TRUE");
        StatusRuntimeException primary = assertThrows(StatusRuntimeException.class,
                () -> applyBatch("S2", 2, List.of(e1)));
        assertEquals(Status.Code.FAILED_PRECONDITION, primary.getStatus().getCode());

        ApplyReply staleOnPrimary = applyBatch("S1", 1, List.of(e1));
        assertEquals(ApplyCode.STALE_EPOCH, staleOnPrimary.getResult());
        assertEquals(2L, staleOnPrimary.getEpoch());
    }

    @Test void divergedReplicaDataRollsBackWholeBatchAndQuarantinesNode() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Phone", "pcs"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1)).getResult());
        signals.seqs.clear();

        EventEnvelope validNext = envelope(1, 2, new StockIn("P-01", 5, "IN-1-2"));
        EventEnvelope exceedsStock = envelope(1, 3, new StockOut("P-01", 99, "OUT-1-3"));

        ApplyReply reply = applyBatch("S1", 1, List.of(validNext, exceedsStock));

        assertEquals(ApplyCode.CONFLICT, reply.getResult());
        assertEquals(1L, reply.getLastAppliedSeq());
        assertEquals(0L, stock("P-01")); // seq 2 was rolled back atomically with seq 3
        assertEquals(1L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals("QUARANTINED", nodeState.read().status());
        assertEquals(List.of(), signals.seqs);
    }

    /** T06: an already-applied seq whose operation_log row is missing cannot be compared, so it is a CONFLICT. */
    @Test void alreadyAppliedSeqWithoutLogRowReturnsConflictAndQuarantines() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Pen", "pcs"));
        EventEnvelope e2 = envelope(1, 2, new StockIn("P-01", 4, "IN-1-2"));
        assertEquals(ApplyCode.APPLIED, applyBatch("S1", 1, List.of(e1)).getResult());
        jdbc.update("UPDATE node_state SET last_applied_seq = 2 WHERE singleton = TRUE"); // seq 2 has no log row

        ApplyReply reply = applyBatch("S1", 1, List.of(e2));

        assertEquals(ApplyCode.CONFLICT, reply.getResult());
        assertEquals(2L, reply.getLastAppliedSeq());
        assertTrue(reply.getMessage().contains("Missing operation_log entry"));
        assertEquals("QUARANTINED", nodeState.read().status());
    }

    /** The quarantine transaction after a diverged batch leaves a node that is no longer a READY replica alone. */
    @Test void quarantineAfterDivergenceKeepsStateOfNodeThatIsNoLongerReadyReplica() {
        EventEnvelope failed = envelope(1, 1, new StockOut("P-01", 1, "OUT-1-1"));
        ReplicaDivergedException divergence =
                new ReplicaDivergedException(failed, new IllegalStateException("not enough stock"));

        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 2 WHERE singleton = TRUE");
        DeliveryReceipt promoted = applyService.quarantineAfterDivergence("S1", 3, divergence);
        assertEquals(ReplicationTransport.ApplyCode.CONFLICT, promoted.code());
        assertEquals(2L, promoted.receiverEpoch());
        assertEquals("PRIMARY", nodeState.read().role());
        assertEquals(2L, nodeState.read().epoch());
        assertEquals("READY", nodeState.read().status());

        jdbc.update("UPDATE node_state SET role = 'REPLICA', status = 'RESTORING' WHERE singleton = TRUE");
        applyService.quarantineAfterDivergence("S1", 3, divergence);
        assertEquals("RESTORING", nodeState.read().status());
        assertEquals(2L, nodeState.read().epoch());
    }

    @Test void rejectsMalformedOrNonContiguousBatchesWithInvalidArgument() {
        EventEnvelope e1 = envelope(1, 1, new ProductCreated("P-01", "Cable", "pcs"));
        EventEnvelope e3 = envelope(1, 3, new StockIn("P-01", 5, "IN-1-3"));

        // Empty batch
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S1").setEpoch(1).build());

        // Non-contiguous seq (1 -> 3)
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S1").setEpoch(1)
                .addEvents(codec.toReplicationEvent(e1))
                .addEvents(codec.toReplicationEvent(e3))
                .build());

        // Invalid sender epoch
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S1").setEpoch(0)
                .addEvents(codec.toReplicationEvent(e1))
                .build());

        // Event epoch newer than the sender's epoch
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S2").setEpoch(1)
                .addEvents(codec.toReplicationEvent(envelope(2, 1, new ProductCreated("P-01", "Cable", "pcs"))))
                .build());

        // Event epoch decreasing along seq
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S2").setEpoch(2)
                .addEvents(codec.toReplicationEvent(envelope(2, 1, new ProductCreated("P-01", "Cable", "pcs"))))
                .addEvents(codec.toReplicationEvent(envelope(1, 2, new StockIn("P-01", 5, "IN-1-2"))))
                .build());

        // Mismatched destination_node_id (test node is S1)
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S2").setDestinationNodeId("S4").setEpoch(1)
                .addEvents(codec.toReplicationEvent(e1))
                .build());

        // Malformed wire event (not a UUID)
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S1").setEpoch(1)
                .addEvents(ReplicationEvent.newBuilder()
                        .setEventId("not-a-uuid").setEpoch(1).setSeq(1)
                        .setOperation(OperationType.CREATE_PRODUCT)
                        .setProductCode("P-01").setProductName("Cable").setUnit("pcs")
                        .setRequestId(UUID.randomUUID().toString()).setSchemaVersion(1))
                .build());

        // Duplicate event_id within the same batch
        EventEnvelope sameIdAtSeq2 = codec.envelope(e1.eventId(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 5, "IN-1-2"));
        assertInvalidArgument(EventBatch.newBuilder().setSourceNodeId("S1").setEpoch(1)
                .addEvents(codec.toReplicationEvent(e1))
                .addEvents(codec.toReplicationEvent(sameIdAtSeq2))
                .build());

        assertEquals(0L, nodeState.read().lastAppliedSeq());
        assertEquals("READY", nodeState.read().status());
    }

    private void assertInvalidArgument(EventBatch batch) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class,
                () -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).applyEvents(batch));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
    }

    private ApplyReply applyBatch(String sourceNodeId, long senderEpoch, List<EventEnvelope> events) {
        EventBatch.Builder builder = EventBatch.newBuilder()
                .setSourceNodeId(sourceNodeId)
                .setDestinationNodeId("S1")
                .setEpoch(senderEpoch);
        for (EventEnvelope event : events) {
            builder.addEvents(codec.toReplicationEvent(event));
        }
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS).applyEvents(builder.build());
    }

    private EventEnvelope envelope(long epoch, long seq, EventPayload payload) {
        UUID requestId = payload.type() == EventType.EPOCH_START ? null : UUID.randomUUID();
        return codec.envelope(UUID.randomUUID(), epoch, seq, requestId, payload);
    }

    private long stock(String productCode) {
        return jdbc.queryForObject("SELECT quantity FROM inventory WHERE product_code = ?", Long.class, productCode);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class CommitSignals {
        final List<Long> seqs = new CopyOnWriteArrayList<>();

        @TransactionalEventListener
        void onCommitted(EventsCommitted event) {
            seqs.add(event.lastSeq());
        }
    }
}
