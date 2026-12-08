package edu.inventory.node.policy;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.PolicyType;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.ApplyCode;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.InvalidRequestException;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.ProcessedRequestRepository;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.grpc.InventoryGrpcService;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.inventory.Command;
import edu.inventory.node.inventory.InventoryCommandService;
import edu.inventory.node.replication.PeerStatusProbe;
import edu.inventory.node.replication.ReplicationLogRepository;
import edu.inventory.node.replication.ReplicationProgressRepository;
import edu.inventory.node.replication.ReplicationSender;
import edu.inventory.node.replication.RetryBackoff;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;
import java.util.concurrent.ExecutorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/** T19 – Runtime policy update acceptance scenarios. */
class PolicyUpdateIT extends AbstractNodeIT {
    private static final Instant T19_START = Instant.parse("2026-12-05T00:00:00Z");

    @TestBean(methodName = "simulatedClock") Clock clock;
    @Autowired JdbcTemplate jdbc;
    @Autowired PolicyUpdateService updates;
    @Autowired NodeStateRepository nodeState;
    @Autowired InventoryCommandService commands;
    @Autowired ClusterProperties cluster;
    @Autowired ReplicationLogRepository logRepository;
    @Autowired ReplicationProgressRepository progressRepository;
    @Autowired ReplicationPolicyRegistry policies;
    @Autowired RetryBackoff retryBackoff;
    @Autowired ApplicationEventPublisher publisher;
    @Autowired StartupGate startupGate;
    @Autowired ProcessedRequestRepository processedRequests;
    @Autowired PolicyConfigurationRepository configuration;
    @Autowired EventApplier applier;
    @Autowired EventCodec codec;
    @Autowired PlatformTransactionManager transactionManager;

    static Clock simulatedClock() {
        return new MutableClock(T19_START, ZoneOffset.UTC);
    }

    @BeforeEach @AfterEach
    void resetDatabase() {
        ((MutableClock) clock).setInstant(T19_START);
        jdbc.update("DELETE FROM processed_requests");
        jdbc.update("DELETE FROM stock_in");
        jdbc.update("DELETE FROM stock_out");
        jdbc.update("DELETE FROM inventory");
        jdbc.update("DELETE FROM products");
        jdbc.update("DELETE FROM operation_log");
        jdbc.update("DELETE FROM replication_progress");
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'READY', epoch = 1, "
                + "last_issued_seq = 0, last_applied_seq = 0 WHERE singleton = TRUE");
    }

    /** T19 – S3 keeps the 30-second delay for old events and uses 5 seconds only after POLICY_CHANGE. */
    @Test
    void t19S3AppliesTheNewDelayOnlyToLaterEventsAndShipsAContiguousDuePrefix() {
        updates.update(UUID.randomUUID(), PolicyParameter.DELAY_SECONDS, 30);
        createBusiness("T19-S3-OLD");
        updates.update(UUID.randomUUID(), PolicyParameter.DELAY_SECONDS, 5);
        createBusiness("T19-S3-NEW");

        RecordingTransport transport = new RecordingTransport(false, clock);
        ReplicationSender sender = sender("S1", "PRIMARY", transport);
        MutableClock simulated = (MutableClock) clock;
        List<CommittedEvent> events = logRepository.findAfterSeq(0, 10);
        assertEquals(T19_START.plusSeconds(30), events.get(1).committedAt().plusSeconds(30),
                "the old business event retains its original 30-second eligibility time");
        assertEquals(T19_START.plusSeconds(30), events.get(2).committedAt().plusSeconds(30),
                "the POLICY_CHANGE itself still uses the policy effective before its own seq");
        assertEquals(T19_START.plusSeconds(5), events.get(3).committedAt().plusSeconds(5),
                "the new business event is eligible after five seconds");

        simulated.advance(Duration.ofSeconds(4));
        sender.dispatchDestination("S3");
        assertEquals(List.of(), transport.sequences());

        simulated.advance(Duration.ofSeconds(1));
        sender.dispatchDestination("S3");
        assertEquals(List.of(List.of(1L)), transport.sequences());
        assertEquals(List.of(T19_START.plusSeconds(5)), transport.sendTimes());

        simulated.advance(Duration.ofSeconds(24));
        sender.dispatchDestination("S3");
        assertEquals(List.of(List.of(1L)), transport.sequences(), "old seq 2 still blocks already-due seq 4");

        simulated.advance(Duration.ofSeconds(1));
        sender.dispatchDestination("S3");
        assertEquals(List.of(List.of(1L), List.of(2L, 3L, 4L)), transport.sequences());
        assertEquals(List.of(T19_START.plusSeconds(5), T19_START.plusSeconds(30)), transport.sendTimes());
        assertEquals(List.of(1L, 2L, 3L, 4L), transport.sequences().stream().flatMap(List::stream).toList());
    }

    /** T19 – an in-flight S4 batch stays fixed while UpdatePolicy changes the following batch size to five. */
    @Test
    void t19S4KeepsTheInFlightBatchAndUsesFiveBusinessEventsForTheNextBatch() throws Exception {
        assertEquals(3, jdbc.queryForObject("SELECT batch_size FROM replication_policy WHERE singleton = TRUE", Integer.class));
        createBusiness("T19-S4-1");
        createBusiness("T19-S4-2");
        createBusiness("T19-S4-3");

        RecordingTransport transport = new RecordingTransport(true, clock);
        ReplicationSender sender = sender("S2", "REPLICA", transport);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<?> dispatch = executor.submit(() -> sender.dispatchDestination("S4"));
        try {
            assertTrue(transport.awaitFirstCall(10, TimeUnit.SECONDS), "S4 transport should hold the first batch");
            List<List<Long>> whileInFlight = transport.sequences();
            assertEquals(List.of(List.of(1L, 2L, 3L)), whileInFlight);

            var updated = updates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 5);
            assertEquals(2, updated.configurationVersion());
            assertEquals(5, jdbc.queryForObject("SELECT batch_size FROM replication_policy WHERE singleton = TRUE", Integer.class));
            assertEquals(T19_START, jdbc.queryForObject("SELECT committed_at FROM operation_log WHERE seq = 4",
                    java.time.OffsetDateTime.class).toInstant());
            assertEquals(whileInFlight, transport.sequences(), "the held transport call must retain its original batch");

            createBusiness("T19-S4-4");
            createBusiness("T19-S4-5");
            createBusiness("T19-S4-6");
            createBusiness("T19-S4-7");
            createBusiness("T19-S4-8");
            transport.releaseFirstCall();
            dispatch.get(10, TimeUnit.SECONDS);
        } finally {
            transport.releaseFirstCall();
            if (!dispatch.isDone()) dispatch.cancel(true);
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "S4 dispatch executor should stop");
        }

        List<List<EventEnvelope>> batches = transport.batches();
        assertEquals(List.of(1L, 2L, 3L), sequences(batches.get(0)));
        assertEquals(List.of(4L, 5L, 6L, 7L, 8L, 9L), sequences(batches.get(1)));
        assertEquals(3, batches.get(0).stream().filter(event -> event.type().isBusiness()).count());
        assertEquals(5, batches.get(1).stream().filter(event -> event.type().isBusiness()).count());
        assertEquals("POLICY_CHANGE", batches.get(1).getFirst().type().name());
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
                batches.stream().flatMap(List::stream).map(EventEnvelope::seq).toList());
    }

    private void createBusiness(String productCode) {
        commands.execute(new Command.CreateProduct(UUID.randomUUID(), productCode, "T19 item", "pcs"));
    }

    private ReplicationSender sender(String nodeId, String role, ReplicationTransport transport) {
        PeerStatusProbe unexpectedProbe = destination -> {
            throw new AssertionError("peer status probe is not expected in epoch 1: " + destination);
        };
        return new ReplicationSender(new NodeProperties(nodeId, role, grpcPort()), cluster, nodeState,
                logRepository, progressRepository, policies, transport, unexpectedProbe, retryBackoff,
                clock, publisher, startupGate);
    }

    private static List<Long> sequences(List<EventEnvelope> events) {
        return events.stream().map(EventEnvelope::seq).toList();
    }

    private static final class RecordingTransport implements ReplicationTransport {
        private final boolean holdFirstCall;
        private final Clock clock;
        private final AtomicBoolean shouldHold;
        private final CountDownLatch firstCallEntered = new CountDownLatch(1);
        private final CountDownLatch releaseFirstCall = new CountDownLatch(1);
        private final List<List<EventEnvelope>> batches = new CopyOnWriteArrayList<>();
        private final List<Instant> sendTimes = new CopyOnWriteArrayList<>();

        private RecordingTransport(boolean holdFirstCall, Clock clock) {
            this.holdFirstCall = holdFirstCall;
            this.clock = clock;
            this.shouldHold = new AtomicBoolean(holdFirstCall);
        }

        @Override
        public DeliveryReceipt applyEvents(String destinationNode, long senderEpoch, List<EventEnvelope> events) {
            List<EventEnvelope> batch = List.copyOf(events);
            batches.add(batch);
            sendTimes.add(clock.instant());
            if (holdFirstCall && shouldHold.compareAndSet(true, false)) {
                firstCallEntered.countDown();
                try {
                    if (!releaseFirstCall.await(10, TimeUnit.SECONDS))
                        throw new IllegalStateException("test transport was not released");
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while holding the test transport", error);
                }
            }
            return new DeliveryReceipt(ApplyCode.APPLIED, senderEpoch, batch.getLast().seq(), "accepted");
        }

        private boolean awaitFirstCall(long timeout, TimeUnit unit) throws InterruptedException {
            return firstCallEntered.await(timeout, unit);
        }

        private void releaseFirstCall() {
            releaseFirstCall.countDown();
        }

        private List<List<EventEnvelope>> batches() {
            return List.copyOf(batches);
        }

        private List<List<Long>> sequences() {
            return batches.stream().map(PolicyUpdateIT::sequences).toList();
        }

        private List<Instant> sendTimes() {
            return List.copyOf(sendTimes);
        }
    }

    @Test
    void updatesPolicyAndReturnsTheStoredResultForRetries() {
        UUID requestId = UUID.randomUUID();

        var first = updates.update(requestId, PolicyParameter.DELAY_SECONDS, 0);
        var retry = updates.update(requestId, PolicyParameter.DELAY_SECONDS, 0);

        assertTrue(first.accepted());
        assertEquals(2, first.configurationVersion());
        assertEquals(first, retry);
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log WHERE operation_type = 'POLICY_CHANGE'", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM processed_requests WHERE request_id = ?", Integer.class, requestId));
        assertEquals(0, jdbc.queryForObject("SELECT delay_seconds FROM replication_policy", Integer.class));
        assertEquals(1, nodeState.read().lastIssuedSeq());

        assertThrows(InvalidRequestException.class,
                () -> updates.update(requestId, PolicyParameter.DELAY_SECONDS, 1));
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
    }

    @Test
    void acceptsBothPolicyRangeBoundariesAndIncrementsTheVersion() {
        assertEquals(2, updates.update(UUID.randomUUID(), PolicyParameter.DELAY_SECONDS, 0).configurationVersion());
        assertEquals(3, updates.update(UUID.randomUUID(), PolicyParameter.DELAY_SECONDS, 3600).configurationVersion());
        assertEquals(4, updates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 1).configurationVersion());
        assertEquals(5, updates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 100).configurationVersion());
        assertEquals(List.of(2L, 3L, 4L, 5L), jdbc.queryForList(
                "SELECT (payload ->> 'configurationVersion')::bigint FROM operation_log ORDER BY seq", Long.class));
    }

    @Test
    void concurrentRetriesWithTheSameIdCommitOnlyOneEvent() throws Exception {
        UUID requestId = UUID.randomUUID();
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> updateTogether(requestId, ready, start));
            var second = executor.submit(() -> updateTogether(requestId, ready, start));
            ready.await();
            start.countDown();
            assertEquals(first.get(), second.get());
        }
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM processed_requests WHERE request_id = ?",
                Integer.class, requestId));
    }

    private edu.inventory.node.core.EventCodec.PolicyUpdateResult updateTogether(
            UUID requestId, CountDownLatch ready, CountDownLatch start) throws Exception {
        ready.countDown();
        start.await();
        return updates.update(requestId, PolicyParameter.BATCH_SIZE, 7);
    }

    @Test
    void invalidValuesAndUnavailableOrReplicaNodesDoNotWriteEvents() {
        assertThrows(InvalidRequestException.class,
                () -> updates.update(UUID.randomUUID(), PolicyParameter.DELAY_SECONDS, -1));
        assertThrows(InvalidRequestException.class,
                () -> updates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 101));

        jdbc.update("UPDATE node_state SET role = 'REPLICA' WHERE singleton = TRUE");
        assertThrows(edu.inventory.node.core.NotPrimaryException.class,
                () -> updates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 4));
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'RESTORING' WHERE singleton = TRUE");
        assertThrows(edu.inventory.node.core.NodeUnavailableException.class,
                () -> updates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 4));
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
    }

    @Test
    void closedStartupGateRejectsPolicyUpdateWithoutPersistingOrPublishing() {
        ApplicationEventPublisher gatedPublisher = mock(ApplicationEventPublisher.class);
        PolicyUpdateService gatedUpdates = new PolicyUpdateService(nodeState, processedRequests, configuration,
                applier, codec, clock, gatedPublisher, new StartupGate(new StartupCheckProperties(true)));

        assertThrows(NodeUnavailableException.class, () -> new TransactionTemplate(transactionManager)
                .executeWithoutResult(status -> gatedUpdates.update(UUID.randomUUID(), PolicyParameter.BATCH_SIZE, 4)));

        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM processed_requests", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT config_version FROM replication_policy WHERE singleton = TRUE", Integer.class));
        assertEquals(0, nodeState.read().lastIssuedSeq());
        verifyNoInteractions(gatedPublisher);
    }

    @Test
    void grpcUpdatePolicyMapsValidationAndNodeStateErrors() {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        try {
            var client = NodeServiceGrpc.newBlockingStub(channel);
            PolicyUpdateRequest malformedId = request(PolicyType.DELAY_SECONDS, 3600).toBuilder()
                    .setAdminRequestId("1-1-1-1-1").build();
            StatusRuntimeException invalidId = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(malformedId));
            assertEquals(Status.Code.INVALID_ARGUMENT, invalidId.getStatus().getCode());

            PolicyUpdateRequest unknownType = request(PolicyType.DELAY_SECONDS, 3600).toBuilder()
                    .setPolicyTypeValue(99).build();
            StatusRuntimeException invalidType = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(unknownType));
            assertEquals(Status.Code.INVALID_ARGUMENT, invalidType.getStatus().getCode());
            assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));

            UUID requestId = UUID.randomUUID();
            PolicyUpdateRequest validRequest = request(PolicyType.DELAY_SECONDS, 3600).toBuilder()
                    .setAdminRequestId(requestId.toString()).build();
            var accepted = client.updatePolicy(validRequest);
            assertTrue(accepted.getAccepted());
            assertEquals(2, accepted.getConfigurationVersion());

            PolicyUpdateRequest duplicateDifferentPayload = validRequest.toBuilder().setNewValue(3599).build();
            StatusRuntimeException duplicate = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(duplicateDifferentPayload));
            assertEquals(Status.Code.INVALID_ARGUMENT, duplicate.getStatus().getCode());
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));

            StatusRuntimeException invalid = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(request(PolicyType.BATCH_SIZE, 101)));
            assertEquals(Status.Code.INVALID_ARGUMENT, invalid.getStatus().getCode());

            jdbc.update("UPDATE node_state SET role = 'REPLICA' WHERE singleton = TRUE");
            StatusRuntimeException replica = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(request(PolicyType.BATCH_SIZE, 4)));
            assertEquals(Status.Code.FAILED_PRECONDITION, replica.getStatus().getCode());

            jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'RESTORING' WHERE singleton = TRUE");
            StatusRuntimeException restoring = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(request(PolicyType.BATCH_SIZE, 4)));
            assertEquals(Status.Code.UNAVAILABLE, restoring.getStatus().getCode());
        } finally {
            channel.shutdownNow();
        }
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
    }

    @Test
    void malformedStoredPolicyResponseReturnsInternalAndLogsTheCorruption() {
        UUID requestId = UUID.randomUUID();
        PolicyUpdateRequest request = request(PolicyType.DELAY_SECONDS, 12).toBuilder()
                .setAdminRequestId(requestId.toString()).build();
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        Logger logger = (Logger) LoggerFactory.getLogger(InventoryGrpcService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            var client = NodeServiceGrpc.newBlockingStub(channel);
            assertTrue(client.updatePolicy(request).getAccepted());
            jdbc.update("UPDATE processed_requests SET response_payload = '{}'::jsonb WHERE request_id = ?", requestId);

            StatusRuntimeException corrupted = assertThrows(StatusRuntimeException.class,
                    () -> client.updatePolicy(request));
            assertEquals(Status.Code.INTERNAL, corrupted.getStatus().getCode());
            assertTrue(appender.list.stream().anyMatch(event -> event.getLevel().toString().equals("ERROR")
                    && event.getFormattedMessage().equals("unexpected error")
                    && event.getThrowableProxy() != null
                    && event.getThrowableProxy().getClassName().equals(IllegalStateException.class.getName())));
            assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM operation_log", Integer.class));
        } finally {
            logger.detachAppender(appender);
            channel.shutdownNow();
        }
    }

    private static PolicyUpdateRequest request(PolicyType type, int value) {
        return PolicyUpdateRequest.newBuilder().setPolicyType(type).setNewValue(value)
                .setAdminRequestId(UUID.randomUUID().toString()).build();
    }
}
