package edu.inventory.node.replication;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.ReplicationEvent;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Integration tests for {@link GrpcReplicationTransport}, {@link ReplicationProgressRepository},
 * {@link ReplicationSender} and {@link ReplicationWorker} over real gRPC and PostgreSQL.
 * Covers T03 (S1 -> S2 immediate propagation after commit, cumulative ACK and crash-safe resend,
 * and a peer that comes back being reached again at the worker's pace).
 */
@Import(ReplicationTransportIT.FakeS2PeerConfig.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReplicationTransportIT extends AbstractNodeIT {

    private static final FakePeerService FAKE_S2 = new FakePeerService();
    private static Server fakeS2Server;
    private static int fakeS2Port;

    @TestConfiguration(proxyBeanMethods = false)
    static class FakeS2PeerConfig {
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

    private static synchronized void ensureFakeS2Started() {
        if (fakeS2Server != null) {
            return;
        }
        try {
            fakeS2Server = NettyServerBuilder.forPort(0).addService(FAKE_S2).build().start();
            fakeS2Port = fakeS2Server.getPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static final Instant START = Instant.parse("2026-12-04T09:00:00Z");

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    static Clock simulatedClock() {
        return new MutableClock(START, ZoneOffset.UTC);
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;
    /** Spy so the reconnect test can count failed sends with Mockito {@code timeout} instead of sleeping. */
    @MockitoSpyBean GrpcReplicationTransport transport;
    /** Spy so T03 can wait for the cursor update with Mockito {@code timeout} instead of sleeping. */
    @MockitoSpyBean ReplicationProgressRepository progress;
    @Autowired ReplicationSender sender;
    @Autowired ReplicationWorker worker;

    private ManagedChannel primaryChannel;
    private InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub;

    @BeforeAll void openPrimaryChannel() {
        primaryChannel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        inventoryStub = InventoryServiceGrpc.newBlockingStub(primaryChannel);
    }

    @AfterAll void tearDownResources() throws InterruptedException {
        if (primaryChannel != null) {
            primaryChannel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
        synchronized (ReplicationTransportIT.class) {
            if (fakeS2Server != null) {
                fakeS2Server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
                fakeS2Server = null;
            }
        }
    }

    @BeforeEach void resetForTest() {
        // Pause the background worker during setup and deterministic transport tests; T03 auto test starts it.
        worker.stop();
        sender.resetRuntimeState();
        ((MutableClock) clock).setInstant(START);
        clearDatabase();
        FAKE_S2.reset();
    }

    @AfterEach void cleanUpAfterTest() {
        worker.stop();
        sender.resetRuntimeState();
        clearDatabase();
        FAKE_S2.reset();
    }

    private void clearDatabase() {
        for (String table : List.of("replication_progress", "processed_requests", "operation_log",
                "stock_in", "stock_out", "inventory", "products", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    /**
     * T03: primary commits commands via ExecuteCommand and the background worker immediately
     * propagates them over gRPC to S2 and advances replication_progress.last_acked_seq.
     */
    @Test void committedPrimaryCommandsPropagateImmediatelyToS2AndAdvanceCursor() throws InterruptedException {
        CountDownLatch delivered = new CountDownLatch(3);
        List<ReplicationEvent> receivedEvents = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger highestApplied = new AtomicInteger(0);
        FAKE_S2.setHandler((batch, response) -> {
            assertEquals("S1", batch.getSourceNodeId());
            assertEquals("S2", batch.getDestinationNodeId());
            assertEquals(1L, batch.getEpoch());
            for (ReplicationEvent event : batch.getEventsList()) {
                receivedEvents.add(event);
                highestApplied.updateAndGet(cur -> Math.max(cur, (int) event.getSeq()));
                delivered.countDown();
            }
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.APPLIED)
                    .setEpoch(1L)
                    .setLastAppliedSeq(highestApplied.get())
                    .build());
            response.onCompleted();
        });
        worker.start();

        CommandReply c1 = execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode("P-01")
                .setProductName("Keyboard")
                .setUnit("pcs")
                .build());
        CommandReply c2 = execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.STOCK_IN)
                .setProductCode("P-01")
                .setQuantity(10)
                .build());
        CommandReply c3 = execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.STOCK_OUT)
                .setProductCode("P-01")
                .setQuantity(4)
                .build());
        assertTrue(c1.getCommitted() && c2.getCommitted() && c3.getCommitted());

        assertTrue(delivered.await(5, TimeUnit.SECONDS), "worker did not deliver all 3 events to S2 in time");
        awaitLastAckedSeq("S2", 3L, Duration.ofSeconds(5));

        assertEquals(List.of(1L, 2L, 3L), receivedEvents.stream().map(ReplicationEvent::getSeq).toList());
        assertEquals(c1.getEventId(), receivedEvents.get(0).getEventId());
        assertEquals(c2.getEventId(), receivedEvents.get(1).getEventId());
        assertEquals(c3.getEventId(), receivedEvents.get(2).getEventId());
        assertEquals(3L, progress.findLastAckedSeq("S2"));
    }

    /**
     * T03 (lost ACK / crash before ACK): a failed RPC keeps the cursor unchanged, and the next send
     * resends the exact same events (same event_id) and advances on DUPLICATE.
     */
    @Test void lostAckOrUnavailableKeepsCursorUnchangedAndResendsSameEventIds() {
        execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode("P-01")
                .setProductName("Mouse")
                .setUnit("pcs")
                .build());
        execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.STOCK_IN)
                .setProductCode("P-01")
                .setQuantity(5)
                .build());

        AtomicInteger attempts = new AtomicInteger();
        FAKE_S2.setHandler((batch, response) -> {
            if (attempts.incrementAndGet() == 1) {
                response.onError(Status.UNAVAILABLE.withDescription("simulated crash before ACK").asRuntimeException());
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

        assertFalse(sender.dispatchDestination("S2"));
        assertEquals(0L, progress.findLastAckedSeq("S2"));

        // Advance simulated clock past the first retry backoff window (500 ms ±20%) before resending.
        ((MutableClock) clock).advance(Duration.ofSeconds(1));
        assertTrue(sender.dispatchDestination("S2"));
        assertEquals(2L, progress.findLastAckedSeq("S2"));
        assertEquals(2, FAKE_S2.batches.size());
        assertEquals(
                FAKE_S2.batches.get(0).getEventsList().stream().map(ReplicationEvent::getEventId).toList(),
                FAKE_S2.batches.get(1).getEventsList().stream().map(ReplicationEvent::getEventId).toList());
    }

    @Test void cumulativeAckClampsCursorToMaxSentSeq() {
        execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode("P-01")
                .setProductName("Monitor")
                .setUnit("pcs")
                .build());
        execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.STOCK_IN)
                .setProductCode("P-01")
                .setQuantity(8)
                .build());

        FAKE_S2.setHandler((batch, response) -> {
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.APPLIED)
                    .setEpoch(1L)
                    .setLastAppliedSeq(999L)
                    .build());
            response.onCompleted();
        });

        assertTrue(sender.dispatchDestination("S2"));
        assertEquals(2L, progress.findLastAckedSeq("S2"));
    }

    @Test void transportSendsBatchesLargerThan100ForFutureS4RouteAndValidatesArguments() {
        List<EventEnvelope> events = new ArrayList<>(105);
        events.add(codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Cable", "pcs")));
        for (int seq = 2; seq <= 105; seq++) {
            events.add(codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(),
                    new StockIn("P-01", 1, EventCodec.voucherNo(EventType.STOCK_IN, 1, seq))));
        }

        FAKE_S2.setHandler((batch, response) -> {
            response.onNext(ApplyReply.newBuilder()
                    .setResult(ApplyCode.APPLIED)
                    .setEpoch(1L)
                    .setLastAppliedSeq(batch.getEvents(batch.getEventsCount() - 1).getSeq())
                    .build());
            response.onCompleted();
        });

        DeliveryReceipt receipt = transport.applyEvents("s2", 1L, events);
        assertEquals(ReplicationTransport.ApplyCode.APPLIED, receipt.code());
        assertEquals(105L, receipt.lastAppliedSeq());
        assertEquals(105, FAKE_S2.batches.get(0).getEventsCount());

        assertThrows(IllegalArgumentException.class, () -> transport.applyEvents("S2", 1L, List.of()));
        assertThrows(IllegalArgumentException.class, () -> transport.applyEvents("S2", 0L, List.of(events.get(0))));
        assertThrows(IllegalArgumentException.class,
                () -> transport.applyEvents("S2", 1L, List.of(events.get(0), events.get(2))));
        assertThrows(IllegalArgumentException.class,
                () -> transport.applyEvents("S9", 1L, List.of(events.get(0))));
        assertThrows(ReplicationTransportException.class,
                () -> transport.applyEvents("S3", 1L, List.of(events.get(0))));
    }

    /** A reply that is not a valid answer counts as a failed send: the cursor does not move. */
    @Test void invalidReplyIsTreatedAsFailedSendAndKeepsCursor() {
        execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode("P-01")
                .setProductName("Speaker")
                .setUnit("pcs")
                .build());

        for (ApplyReply invalid : List.of(
                ApplyReply.newBuilder().setResult(ApplyCode.APPLY_CODE_UNSPECIFIED).setEpoch(1L).setLastAppliedSeq(1L).build(),
                ApplyReply.newBuilder().setResult(ApplyCode.APPLIED).setEpoch(0L).setLastAppliedSeq(1L).build(),
                ApplyReply.newBuilder().setResult(ApplyCode.APPLIED).setEpoch(1L).setLastAppliedSeq(-1L).build())) {
            FAKE_S2.setHandler((batch, response) -> {
                response.onNext(invalid);
                response.onCompleted();
            });
            ReplicationTransportException error = assertThrows(ReplicationTransportException.class,
                    () -> transport.applyEvents("S2", 1L, List.of(codec.envelope(UUID.randomUUID(), 1, 1,
                            UUID.randomUUID(), new ProductCreated("P-02", "Cable", "pcs")))));
            assertEquals("INVALID_REPLY", error.statusCode());
            ((MutableClock) clock).advance(Duration.ofSeconds(40));
            assertFalse(sender.dispatchDestination("S2"));
            assertEquals(0L, progress.findLastAckedSeq("S2"));
        }
    }

    /**
     * T03 (S2 down, then back): while S2 is down every send fails and the cursor stays; once S2 is back
     * on the same port the worker reaches it on the next due retry without waiting for gRPC's own
     * reconnect backoff (up to ~120 s).
     */
    @Test void peerThatComesBackIsReachedWithoutWaitingForGrpcReconnectBackoff() throws InterruptedException {
        execute(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode("P-01")
                .setProductName("Router")
                .setUnit("pcs")
                .build());

        stopFakeS2();
        try {
            // Trigger 12 consecutive failed sends by advancing the simulated clock past each persistent backoff.
            for (int i = 0; i < 12; i++) {
                assertFalse(sender.dispatchDestination("S2"));
                ((MutableClock) clock).advance(Duration.ofSeconds(40));
            }
            verify(transport, times(12)).applyEvents(eq("S2"), eq(1L), any());
            assertEquals(0L, progress.findLastAckedSeq("S2"));
        } finally {
            startFakeS2OnSamePort();
        }

        worker.start();
        awaitLastAckedSeq("S2", 1L, Duration.ofSeconds(2));
    }

    /**
     * Waits for the stored cursor rather than for the spied {@code advanceAck} call: the spy records
     * the call before the real update commits, so reading right after it can still see the old value.
     */
    private void awaitLastAckedSeq(String peerId, long expected, Duration limit) throws InterruptedException {
        long deadline = System.nanoTime() + limit.toNanos();
        long actual = progress.findLastAckedSeq(peerId);
        while (actual != expected && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(20);
            actual = progress.findLastAckedSeq(peerId);
        }
        assertEquals(expected, actual, "last_acked_seq of " + peerId);
    }

    private static synchronized void stopFakeS2() {
        try {
            fakeS2Server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static synchronized void startFakeS2OnSamePort() {
        try {
            fakeS2Server = NettyServerBuilder.forPort(fakeS2Port).addService(FAKE_S2).build().start();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private CommandReply execute(CommandRequest request) {
        return inventoryStub.withDeadlineAfter(5, TimeUnit.SECONDS).executeCommand(request);
    }

    private static final class FakePeerService extends ReplicationServiceGrpc.ReplicationServiceImplBase {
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
                        .setEpoch(1L)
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
}
