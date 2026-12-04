package edu.inventory.node.replication;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.ReplicationEvent;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.EpochStarted;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for persistent retry backoff, gap/rollback catch-up, conflict pause,
 * stale-epoch notification, and post-promote source cursor handover over real gRPC and PostgreSQL.
 * Covers T07, T08, T09, T21, T27 and source handover for T13/T15.
 */
@Import({ReplicationRetryCatchupIT.FakePeerConfig.class, ReplicationRetryCatchupIT.StaleEpochCollector.class})
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReplicationRetryCatchupIT extends AbstractNodeIT {

    private static final Instant START = Instant.parse("2026-12-04T10:00:00Z");

    private static final FakeReplicationPeer FAKE_S2_REPL = new FakeReplicationPeer();
    private static final FakeStatusPeer FAKE_S2_STATUS = new FakeStatusPeer();
    private static Server fakeS2Server;
    private static int fakeS2Port;

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    static Clock simulatedClock() {
        return new MutableClock(START, ZoneOffset.UTC);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class FakePeerConfig {
        @Bean
        @Primary
        ClusterProperties fakeS2ClusterProperties() {
            ensureFakeS2Started();
            return new ClusterProperties(Map.of(
                    "s1", UNREACHABLE_PEER,
                    "s2", "localhost:" + fakeS2Port,
                    "s3", UNREACHABLE_PEER,
                    "s4", UNREACHABLE_PEER));
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class StaleEpochCollector {
        final List<StaleEpochDetected> events = new CopyOnWriteArrayList<>();

        @EventListener
        void onStaleEpoch(StaleEpochDetected event) {
            events.add(event);
        }
    }

    private static synchronized void ensureFakeS2Started() {
        if (fakeS2Server != null) {
            return;
        }
        try {
            fakeS2Server = NettyServerBuilder.forPort(0)
                    .addService(FAKE_S2_REPL)
                    .addService(FAKE_S2_STATUS)
                    .build()
                    .start();
            fakeS2Port = fakeS2Server.getPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;
    @Autowired EventCodec codec;
    @Autowired EventApplier applier;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired ReplicationProgressRepository progressRepository;
    @Autowired ReplicationSender sender;
    @Autowired ReplicationWorker worker;
    @Autowired StaleEpochCollector staleEpochs;

    private ManagedChannel primaryChannel;
    private InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub;

    @BeforeAll void openChannel() {
        primaryChannel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        inventoryStub = InventoryServiceGrpc.newBlockingStub(primaryChannel);
    }

    @AfterAll void tearDown() throws InterruptedException {
        if (primaryChannel != null) {
            primaryChannel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
        synchronized (ReplicationRetryCatchupIT.class) {
            if (fakeS2Server != null) {
                fakeS2Server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
                fakeS2Server = null;
            }
        }
    }

    @BeforeEach @AfterEach void resetState() {
        worker.stop();
        sender.resetRuntimeState();
        ((MutableClock) clock).setInstant(START);
        staleEpochs.events.clear();
        FAKE_S2_REPL.reset();
        FAKE_S2_STATUS.reset();
        for (String table : List.of("replication_progress", "processed_requests", "operation_log",
                "stock_in", "stock_out", "inventory", "products", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    /**
     * T08, T09, T21: failed sends persist retry_count, next_retry_at (exponential backoff) and
     * last_error in PostgreSQL, wait until next_retry_at, resend the exact same event_ids, and
     * clear retry state on ACK (DUPLICATE).
     */
    @Test void persistsExponentialBackoffAndResendsSameEventIdsAfterPeerReturns() {
        MutableClock simulated = (MutableClock) clock;
        createProduct("P-01");
        stockIn("P-01", 10);

        AtomicInteger attempts = new AtomicInteger();
        FAKE_S2_REPL.setHandler((batch, response) -> {
            int attempt = attempts.incrementAndGet();
            if (attempt == 1) {
                response.onError(Status.UNAVAILABLE.withDescription("network down").asRuntimeException());
                return;
            }
            if (attempt == 2) {
                response.onError(Status.DEADLINE_EXCEEDED.withDescription("ack timeout").asRuntimeException());
                return;
            }
            long maxSeq = batch.getEvents(batch.getEventsCount() - 1).getSeq();
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.DUPLICATE)
                    .setEpoch(1L)
                    .setLastAppliedSeq(maxSeq)
                    .build());
            response.onCompleted();
        });

        // 1st failure: retry_count = 1, next_retry_at in [START + 400ms, START + 600ms]
        assertFalse(sender.dispatchDestination("S2"));
        ReplicationProgress after1 = progressRepository.find("S2");
        assertEquals(0L, after1.lastAckedSeq());
        assertEquals(1, after1.retryCount());
        assertNotNull(after1.nextRetryAt());
        assertTrue(after1.lastError().contains("UNAVAILABLE"));
        long delay1Ms = Duration.between(START, after1.nextRetryAt()).toMillis();
        assertTrue(delay1Ms >= 400 && delay1Ms <= 600, "delay1Ms=" + delay1Ms);

        // Before next_retry_at: skipped without calling peer
        simulated.advance(Duration.ofMillis(100));
        assertFalse(sender.dispatchDestination("S2"));
        assertEquals(1, FAKE_S2_REPL.batches.size());

        // Advance to next_retry_at -> 2nd failure doubles base delay to 1000ms ±20%
        simulated.setInstant(after1.nextRetryAt());
        assertFalse(sender.dispatchDestination("S2"));
        ReplicationProgress after2 = progressRepository.find("S2");
        assertEquals(0L, after2.lastAckedSeq());
        assertEquals(2, after2.retryCount());
        assertTrue(after2.lastError().contains("DEADLINE_EXCEEDED"));
        long delay2Ms = Duration.between(after1.nextRetryAt(), after2.nextRetryAt()).toMillis();
        assertTrue(delay2Ms >= 800 && delay2Ms <= 1_200, "delay2Ms=" + delay2Ms);

        // Advance to 2nd retry deadline -> peer recovers and replies DUPLICATE (T09)
        simulated.setInstant(after2.nextRetryAt());
        assertTrue(sender.dispatchDestination("S2"));
        ReplicationProgress afterAck = progressRepository.find("S2");
        assertEquals(2L, afterAck.lastAckedSeq());
        assertEquals(0, afterAck.retryCount());
        assertNull(afterAck.nextRetryAt());
        assertNull(afterAck.lastError());

        assertEquals(3, FAKE_S2_REPL.batches.size());
        List<String> firstIds = FAKE_S2_REPL.batches.get(0).getEventsList().stream()
                .map(ReplicationEvent::getEventId).toList();
        List<String> thirdIds = FAKE_S2_REPL.batches.get(2).getEventsList().stream()
                .map(ReplicationEvent::getEventId).toList();
        assertEquals(firstIds, thirdIds);
    }

    /** T07: GAP_DETECTED rewinds cursor to receiver's last_applied_seq and catches up immediately. */
    @Test void gapDetectedRewindsCursorAndResendsMissingEvents() {
        createProduct("P-01");
        stockIn("P-01", 2);
        stockIn("P-01", 3);
        stockIn("P-01", 4);
        stockIn("P-01", 5);
        progressRepository.setCursor("S2", 4L);

        AtomicInteger calls = new AtomicInteger();
        FAKE_S2_REPL.setHandler((batch, response) -> {
            if (calls.incrementAndGet() == 1) {
                assertEquals(List.of(5L), batch.getEventsList().stream().map(ReplicationEvent::getSeq).toList());
                response.onNext(ApplyReply.newBuilder()
                        .setResult(ApplyCode.GAP_DETECTED)
                        .setEpoch(1L)
                        .setLastAppliedSeq(2L)
                        .setMessage("expected seq 3")
                        .build());
                response.onCompleted();
                return;
            }
            assertEquals(List.of(3L, 4L, 5L), batch.getEventsList().stream().map(ReplicationEvent::getSeq).toList());
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.APPLIED)
                    .setEpoch(1L)
                    .setLastAppliedSeq(5L)
                    .build());
            response.onCompleted();
        });

        assertTrue(sender.dispatchDestination("S2"));
        assertEquals(5L, progressRepository.findLastAckedSeq("S2"));
        assertEquals(2, calls.get());
    }

    /**
     * T27: replica progress rolled back to non-zero seq 5 (from backup) after primary already ACKed
     * seq 10. Even with no new writes on the primary, the sender probes GetStatus, rewinds its
     * cursor to 5, and resends seq 6..10 without stalling.
     */
    @Test void rolledBackReplicaAtNonZeroSeqIsCaughtUpEvenWithoutNewWrites() {
        MutableClock simulated = (MutableClock) clock;
        createProduct("P-01");
        for (int i = 2; i <= 10; i++) {
            stockIn("P-01", 1);
        }

        // Initial catch-up to seq 10
        assertTrue(sender.dispatchDestination("S2"));
        assertEquals(10L, progressRepository.findLastAckedSeq("S2"));
        FAKE_S2_REPL.batches.clear();

        // Simulate S2 restored from backup at seq 5
        FAKE_S2_STATUS.setStatus("S2", "REPLICA", 1L, 0L, 5L, "READY");

        simulated.advance(ReplicationSender.STATUS_PROBE_INTERVAL);
        assertTrue(sender.dispatchDestination("S2"));

        assertEquals(10L, progressRepository.findLastAckedSeq("S2"));
        assertEquals(1, FAKE_S2_REPL.batches.size());
        assertEquals(List.of(6L, 7L, 8L, 9L, 10L),
                FAKE_S2_REPL.batches.get(0).getEventsList().stream().map(ReplicationEvent::getSeq).toList());
    }

    @Test void conflictPausesSendingUntilPeerRecoversAndStaleEpochNotifiesRecovery() {
        MutableClock simulated = (MutableClock) clock;
        createProduct("P-01");
        stockIn("P-01", 10);

        FAKE_S2_REPL.setHandler((batch, response) -> {
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.CONFLICT)
                    .setEpoch(1L)
                    .setLastAppliedSeq(0L)
                    .setMessage("diverged at seq 1")
                    .build());
            response.onCompleted();
        });
        FAKE_S2_STATUS.setStatus("S2", "REPLICA", 1L, 0L, 0L, "QUARANTINED");

        assertFalse(sender.dispatchDestination("S2"));
        assertTrue(progressRepository.find("S2").lastError().startsWith("CONFLICT:"));
        assertEquals(1, FAKE_S2_REPL.batches.size());

        // Still QUARANTINED after probe interval -> must not send ApplyEvents again
        simulated.advance(ReplicationSender.STATUS_PROBE_INTERVAL);
        assertFalse(sender.dispatchDestination("S2"));
        assertEquals(1, FAKE_S2_REPL.batches.size());

        // Peer finishes replay to seq 1 and becomes READY -> sender resumes and sends seq 2
        FAKE_S2_STATUS.setStatus("S2", "REPLICA", 1L, 0L, 1L, "READY");
        FAKE_S2_REPL.setHandler((batch, response) -> {
            assertEquals(List.of(2L), batch.getEventsList().stream().map(ReplicationEvent::getSeq).toList());
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.APPLIED)
                    .setEpoch(1L)
                    .setLastAppliedSeq(2L)
                    .build());
            response.onCompleted();
        });
        simulated.advance(ReplicationSender.STATUS_PROBE_INTERVAL);
        assertTrue(sender.dispatchDestination("S2"));
        assertEquals(2L, progressRepository.findLastAckedSeq("S2"));

        // STALE_EPOCH on a subsequent send notifies recovery
        stockIn("P-01", 5);
        FAKE_S2_REPL.setHandler((batch, response) -> {
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.STALE_EPOCH)
                    .setEpoch(2L)
                    .setLastAppliedSeq(2L)
                    .build());
            response.onCompleted();
        });
        assertFalse(sender.dispatchDestination("S2"));
        assertEquals(List.of(new StaleEpochDetected(2L, "S2", "ApplyEvents")), staleEpochs.events);
    }

    /**
     * T13 / T15: when a node becomes a source in epoch 2 (EPOCH_START at start_seq = 4), it queries
     * GetStatus on the replica and sets cursor = min(last_applied_seq, start_seq - 1) so the replica
     * always receives EPOCH_START even if it held a lost write from the old primary at seq >= 4.
     */
    @Test void postPromoteSourceHandoverSetsCursorToMinOfPeerAppliedAndStartSeqMinusOne() {
        createProduct("P-01");
        stockIn("P-01", 10);
        stockIn("P-01", 5);

        // Simulate epoch 2 starting at seq 4 with EPOCH_START, followed by seq 5
        jdbc.update("UPDATE node_state SET epoch = 2 WHERE singleton = TRUE");
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.executeWithoutResult(status -> {
            nodeState.lockForWrite();
            IssuedSeq issued = nodeState.issueNextSeq();
            EventEnvelope epochStart = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(), null,
                    new EpochStarted("S1", "S2"));
            applier.apply(epochStart, clock.instant());
        });
        stockIn("P-01", 7);

        // S2 held lost writes up to seq 6 from an isolated old primary
        FAKE_S2_STATUS.setStatus("S2", "REPLICA", 1L, 0L, 6L, "READY");
        FAKE_S2_REPL.setHandler((batch, response) -> {
            assertEquals(2L, batch.getEpoch());
            assertEquals(List.of(4L, 5L), batch.getEventsList().stream().map(ReplicationEvent::getSeq).toList());
            assertEquals(OperationType.EPOCH_START, batch.getEvents(0).getOperation());
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.APPLIED)
                    .setEpoch(2L)
                    .setLastAppliedSeq(5L)
                    .build());
            response.onCompleted();
        });

        assertTrue(sender.dispatchDestination("S2"));
        assertEquals(5L, progressRepository.findLastAckedSeq("S2"));
        assertEquals(1, FAKE_S2_REPL.batches.size());
    }

    private void createProduct(String code) {
        inventoryStub.withDeadlineAfter(5, TimeUnit.SECONDS).executeCommand(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode(code)
                .setProductName("Item " + code)
                .setUnit("pcs")
                .build());
    }

    private void stockIn(String code, long quantity) {
        inventoryStub.withDeadlineAfter(5, TimeUnit.SECONDS).executeCommand(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.STOCK_IN)
                .setProductCode(code)
                .setQuantity(quantity)
                .build());
    }

    private static final class FakeReplicationPeer extends ReplicationServiceGrpc.ReplicationServiceImplBase {
        final List<EventBatch> batches = new CopyOnWriteArrayList<>();
        private final AtomicReference<BiConsumer<EventBatch, StreamObserver<ApplyReply>>> handler =
                new AtomicReference<>();

        void setHandler(BiConsumer<EventBatch, StreamObserver<ApplyReply>> handler) {
            this.handler.set(handler);
        }

        void reset() {
            batches.clear();
            handler.set((batch, response) -> {
                long lastSeq = batch.getEvents(batch.getEventsCount() - 1).getSeq();
                response.onNext(ApplyReply.newBuilder()
                        .setResult(ApplyCode.APPLIED)
                        .setEpoch(batch.getEpoch())
                        .setLastAppliedSeq(lastSeq)
                        .build());
                response.onCompleted();
            });
        }

        @Override
        public void applyEvents(EventBatch request, StreamObserver<ApplyReply> responseObserver) {
            batches.add(request);
            handler.get().accept(request, responseObserver);
        }
    }

    private static final class FakeStatusPeer extends NodeServiceGrpc.NodeServiceImplBase {
        private final AtomicReference<NodeStatusReply> reply = new AtomicReference<>();

        void reset() {
            setStatus("S2", "REPLICA", 1L, 0L, 0L, "READY");
        }

        void setStatus(String nodeId, String role, long epoch, long issued, long applied, String status) {
            reply.set(NodeStatusReply.newBuilder()
                    .setNodeId(nodeId)
                    .setRole(role)
                    .setEpoch(epoch)
                    .setLastIssuedSeq(issued)
                    .setLastAppliedSeq(applied)
                    .setStatus(status)
                    .build());
        }

        @Override
        public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> responseObserver) {
            responseObserver.onNext(reply.get());
            responseObserver.onCompleted();
        }
    }
}
