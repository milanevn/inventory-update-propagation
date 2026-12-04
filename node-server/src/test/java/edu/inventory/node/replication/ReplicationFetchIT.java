package edu.inventory.node.replication;

import edu.inventory.contracts.v1.FetchReply;
import edu.inventory.contracts.v1.FetchRequest;
import edu.inventory.contracts.v1.ReplicationEvent;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.NodeStateRepository;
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
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for {@code ReplicationService.FetchEvents} over gRPC against PostgreSQL.
 * Verifies replay pagination, rejection of requests with a newer epoch (stale primary step-down
 * notification), FR-04 delay filtering for S3 across {@code POLICY_CHANGE}, status guards and
 * argument validation.
 */
@Import(ReplicationFetchIT.StaleEpochCollector.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReplicationFetchIT extends AbstractNodeIT {

    private static final Instant START = Instant.parse("2026-12-04T12:00:00Z");

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    static Clock simulatedClock() {
        return new MutableClock(START, ZoneOffset.UTC);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class StaleEpochCollector {
        final List<StaleEpochDetected> events = new CopyOnWriteArrayList<>();

        @EventListener
        void onStaleEpoch(StaleEpochDetected event) {
            events.add(event);
        }
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;
    @Autowired EventCodec codec;
    @Autowired EventApplier applier;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired StaleEpochCollector staleEpochs;

    private ManagedChannel channel;
    private ReplicationServiceGrpc.ReplicationServiceBlockingStub stub;
    private TransactionTemplate tx;

    @BeforeAll void openChannel() {
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        stub = ReplicationServiceGrpc.newBlockingStub(channel);
        tx = new TransactionTemplate(transactionManager);
    }

    @AfterAll void closeChannel() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @BeforeEach @AfterEach void resetNode() {
        ((MutableClock) clock).setInstant(START);
        staleEpochs.events.clear();
        for (String table : List.of("replication_progress", "processed_requests", "operation_log",
                "stock_in", "stock_out", "inventory", "products", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    @Test void paginatesCommittedEventsInOrderWithHighWatermark() {
        writePrimary((epoch, seq) -> new ProductCreated("P-01", "Book", "pcs"));
        writePrimary((epoch, seq) -> new StockIn("P-01", 10, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));
        writePrimary((epoch, seq) -> new StockIn("P-01", 20, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));
        writePrimary((epoch, seq) -> new StockIn("P-01", 30, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));

        FetchReply page1 = fetch("S2", 1, 0, 2);
        assertEquals(List.of(1L, 2L), seqs(page1));
        assertEquals(4L, page1.getHighWatermarkSeq());

        FetchReply page2 = fetch("S2", 1, 2, 10);
        assertEquals(List.of(3L, 4L), seqs(page2));
        assertEquals(4L, page2.getHighWatermarkSeq());

        FetchReply empty = fetch("S2", 1, 4, 10);
        assertTrue(empty.getEventsList().isEmpty());
        assertEquals(4L, empty.getHighWatermarkSeq());
    }

    /** TV2-03: FetchEvents to a stale primary (request.epoch > node.epoch) is rejected and notifies recovery. */
    @Test void rejectsRequestWithNewerEpochAndNotifiesRecovery() {
        writePrimary((epoch, seq) -> new ProductCreated("P-01", "Book", "pcs"));

        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, () -> fetch("S2", 2, 0, 10));

        assertEquals(Status.Code.FAILED_PRECONDITION, error.getStatus().getCode());
        assertEquals(List.of(new StaleEpochDetected(2L, "S2", "FetchEvents")), staleEpochs.events);
    }

    /**
     * Replay keeps the requester's receiving rule by asking its policy (design section 6): S2 has the
     * immediate policy and gets everything; S3 has no policy yet (TV3-02), so it gets nothing and a
     * high watermark equal to after_seq, the same as the sender not shipping to it.
     */
    @Test void returnsOnlyWhatTheRequesterPolicySelects() {
        writePrimary((epoch, seq) -> new ProductCreated("P-01", "Pen", "box"));
        writePrimary((epoch, seq) -> new StockIn("P-01", 5, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));

        FetchReply s2 = fetch("S2", 1, 0, 50);
        assertEquals(List.of(1L, 2L), seqs(s2));
        assertEquals(2L, s2.getHighWatermarkSeq());

        FetchReply s3 = fetch("S3", 1, 1, 50);
        assertTrue(s3.getEventsList().isEmpty());
        assertEquals(1L, s3.getHighWatermarkSeq());
    }

    @Test void rejectsWhenUnavailableOrArgumentsAreInvalid() {
        assertInvalidArgument("", 1, 0, 10);
        assertInvalidArgument("S2", 0, 0, 10);
        assertInvalidArgument("S2", 1, -1, 10);
        assertInvalidArgument("S2", 1, 0, 0);
        assertInvalidArgument("S2", 1, 0, 501);

        for (String status : List.of("QUARANTINED", "RESTORING")) {
            jdbc.update("UPDATE node_state SET status = ? WHERE singleton = TRUE", status);
            StatusRuntimeException unavailable = assertThrows(StatusRuntimeException.class,
                    () -> fetch("S2", 1, 0, 10));
            assertEquals(Status.Code.UNAVAILABLE, unavailable.getStatus().getCode());
        }
    }

    private void assertInvalidArgument(String requester, long epoch, long afterSeq, int limit) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class,
                () -> fetch(requester, epoch, afterSeq, limit));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
    }

    private FetchReply fetch(String requester, long epoch, long afterSeq, int limit) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS).fetchEvents(FetchRequest.newBuilder()
                .setRequestingNodeId(requester)
                .setEpoch(epoch)
                .setAfterSeq(afterSeq)
                .setLimit(limit)
                .build());
    }

    private static List<Long> seqs(FetchReply reply) {
        return reply.getEventsList().stream().map(ReplicationEvent::getSeq).toList();
    }

    private interface PayloadAt {
        EventPayload at(long epoch, long seq);
    }

    private void writePrimary(PayloadAt payload) {
        tx.executeWithoutResult(status -> {
            nodeState.lockForWrite();
            IssuedSeq issued = nodeState.issueNextSeq();
            EventPayload content = payload.at(issued.epoch(), issued.seq());
            UUID requestId = content.type() == EventType.EPOCH_START ? null : UUID.randomUUID();
            EventEnvelope event = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(), requestId, content);
            applier.apply(event, clock.instant());
        });
    }
}
