package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.EventPayload.StockOut;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.replication.ReplicationTransportException;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T12 (part of M2): tests replay resumption after mid-replay failure and verification that
 * {@code QUARANTINED} / {@code RESTORING} nodes reject reads and {@code Promote} with {@code UNAVAILABLE}
 * while {@code GetStatus} continues to report the recovery state.
 */
class ReplayInterruptionIT extends AbstractNodeIT {

    private static final Instant START = Instant.parse("2026-12-08T08:00:00Z");

    private static final AtomicBoolean FAIL_SECOND_PAGE = new AtomicBoolean(false);
    private static List<EventEnvelope> SCRIPTED_EVENTS = List.of();
    private static PeerStatus SCRIPTED_PRIMARY = new PeerStatus("S2", "PRIMARY", 1, 3, 3, "READY");

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    @TestBean(methodName = "scriptedPeers")
    PeerStatusClient peerStatusClient;

    @TestBean(methodName = "scriptedFetcher")
    ReplayFetchClient fetchClient;

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;
    @Autowired ReplayService replayService;
    @Autowired ReplayWorker replayWorker;
    @Autowired EventCodec codec;
    @Autowired NodeProperties properties;
    @Autowired PlatformTransactionManager transactionManager;

    private ManagedChannel channel;

    static Clock simulatedClock() {
        return new MutableClock(START, ZoneOffset.UTC);
    }

    static PeerStatusClient scriptedPeers() {
        return id -> "S2".equals(id) ? Optional.ofNullable(SCRIPTED_PRIMARY) : Optional.empty();
    }

    static ReplayFetchClient scriptedFetcher() {
        return (source, requester, epoch, afterSeq, limit) -> {
            if (afterSeq == 0) {
                return new FetchBatch(SCRIPTED_EVENTS.subList(0, 2), SCRIPTED_EVENTS.size());
            }
            if (FAIL_SECOND_PAGE.get()) {
                throw new ReplicationTransportException(source, "UNAVAILABLE", "simulated crash mid-replay", null);
            }
            List<EventEnvelope> rest = SCRIPTED_EVENTS.stream().filter(e -> e.seq() > afterSeq).toList();
            return new FetchBatch(rest, SCRIPTED_EVENTS.size());
        };
    }

    @BeforeEach void setUp() {
        replayWorker.stop();
        FAIL_SECOND_PAGE.set(false);
        SCRIPTED_PRIMARY = new PeerStatus("S2", "PRIMARY", 1, 3, 3, "READY");
        clearTables();
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
    }

    @AfterEach void tearDown() throws InterruptedException {
        replayWorker.stop();
        if (channel != null) {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
        clearTables();
    }

    /** T12: interrupted after page 1 keeps RESTORING + last_applied_seq = 2 and resumes from seq 3 on restart. */
    @Test void interruptedReplayResumesFromLastAppliedSeqWithoutReWipingAndBlocksReadsAndPromote() {
        SCRIPTED_EVENTS = List.of(
                codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(), new ProductCreated("P-01", "Laptop", "pcs")),
                codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(), new StockIn("P-01", 10, "IN-1-2")),
                codec.envelope(UUID.randomUUID(), 1, 3, UUID.randomUUID(), new StockOut("P-01", 4, "OUT-1-3")));

        // Seed corrupted/stale data + replication_progress + epoch_history to verify full table wipe on recovery start.
        jdbc.update("INSERT INTO products (product_code, product_name, unit) VALUES ('STALE', 'Stale', 'pcs')");
        jdbc.update("INSERT INTO inventory (product_code, quantity) VALUES ('STALE', 50)");
        jdbc.update("INSERT INTO replication_progress (peer_id, last_acked_seq) VALUES ('S4', 9)");
        jdbc.update("INSERT INTO epoch_history (epoch, start_seq, node_id, s4_source_node) VALUES (2, 10, 'S2', 'S2')");
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 5, "
                + "status = 'QUARANTINED' WHERE singleton = TRUE");

        assertUnavailable(() -> InventoryServiceGrpc.newBlockingStub(channel)
                .getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build()));
        assertUnavailable(() -> NodeServiceGrpc.newBlockingStub(channel)
                .promote(PromoteRequest.newBuilder().setExpectedEpoch(1).build()));

        // Page 1 commits seq 1..2; page 2 fails mid-replay.
        FAIL_SECOND_PAGE.set(true);
        assertFalse(replayService.recoverOnce());

        NodeState midState = nodeState.read();
        assertEquals("REPLICA", midState.role());
        assertEquals("RESTORING", midState.status());
        assertEquals(2L, midState.lastAppliedSeq());
        assertEquals(0L, count("replication_progress"));
        assertEquals(0L, count("epoch_history"));
        assertEquals(0L, jdbc.queryForObject(
                "SELECT count(*) FROM products WHERE product_code = 'STALE'", Long.class));
        assertEquals("RESTORING", NodeServiceGrpc.newBlockingStub(channel)
                .getStatus(NodeStatusRequest.getDefaultInstance()).getStatus());
        assertUnavailable(() -> InventoryServiceGrpc.newBlockingStub(channel)
                .getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build()));
        assertUnavailable(() -> NodeServiceGrpc.newBlockingStub(channel)
                .promote(PromoteRequest.newBuilder().setExpectedEpoch(1).build()));

        // Primary recovers: next pass must resume from after_seq = 2 (without wiping 1..2) and become READY.
        FAIL_SECOND_PAGE.set(false);
        assertTrue(replayService.recoverOnce());

        NodeState done = nodeState.read();
        assertEquals("READY", done.status());
        assertEquals(3L, done.lastAppliedSeq());
        assertEquals(6L, InventoryServiceGrpc.newBlockingStub(channel)
                .getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build()).getQuantity());
    }

    private long count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class);
    }

    private void clearTables() {
        for (String table : RecoveryRepository.TABLES_TO_CLEAR) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    private static void assertUnavailable(Executable call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call);
        assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode(), error::toString);
    }
}
