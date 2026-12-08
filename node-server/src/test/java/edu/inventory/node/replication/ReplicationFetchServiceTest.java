package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.policy.BatchReplicationPolicy;
import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ImmediateReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicyRegistry;
import edu.inventory.node.replication.ReplicationFetchService.FetchResult;
import edu.inventory.node.support.MutableClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

/** FetchEvents returns what the requester's policy selects (design section 6, replay keeps FR-04 and S4 batches). */
@ExtendWith(MockitoExtension.class)
class ReplicationFetchServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");

    @Mock NodeStateRepository nodeState;
    @Mock ReplicationLogRepository logRepository;
    @Mock ApplicationEventPublisher publisher;
    @Mock PlatformTransactionManager transactionManager;

    private Instant seenNow;

    @BeforeEach void setUp() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 10, 10, "READY"));
    }

    private ReplicationFetchService serviceWith(ReplicationPolicy... policies) {
        return new ReplicationFetchService(new NodeProperties("S1", "PRIMARY", 9101), nodeState, logRepository,
                new ReplicationPolicyRegistry(List.of(policies)), new MutableClock(NOW, ZoneOffset.UTC),
                publisher, new StartupGate(new StartupCheckProperties(false)), transactionManager);
    }

    private ReplicationPolicy policy(BiFunction<Long, List<CommittedEvent>, List<CommittedEvent>> select,
                                     String destination) {
        return new ReplicationPolicy() {
            @Override
            public Set<String> destinationNodeIds() {
                return Set.of(destination);
            }

            @Override
            public List<CommittedEvent> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
                seenNow = now;
                return select.apply(afterSeq, candidates);
            }
        };
    }

    @Test void policySelectingEverythingGetsNodeHighWatermark() {
        when(logRepository.findAfterSeq(4L, 3)).thenReturn(events(5, 7));

        FetchResult result = serviceWith(new ImmediateReplicationPolicy()).fetchEvents("s2", 1, 4, 3);

        assertEquals(List.of(5L, 6L, 7L), seqs(result));
        assertEquals(10L, result.highWatermarkSeq());
    }

    /** S3: events not yet due are held back; the high watermark stops at the last returned seq. */
    @Test void policyHoldingEventsBackEndsHighWatermarkAtLastReturnedSeq() {
        when(logRepository.findAfterSeq(4L, 50)).thenReturn(events(5, 10));
        ReplicationFetchService service = serviceWith(
                policy((afterSeq, candidates) -> candidates.stream()
                        .filter(event -> event.envelope().seq() <= 6).toList(), "S3"));

        FetchResult result = service.fetchEvents("S3", 1, 4, 50);

        assertEquals(List.of(5L, 6L), seqs(result));
        assertEquals(6L, result.highWatermarkSeq());
        assertEquals(NOW, seenNow);
    }

    /**
     * S4 with the real batch policy (default batch size 3), which selects one batch per call: every
     * complete batch in the page is returned, the incomplete tail is held back.
     */
    @Test void returnsEveryCompleteS4BatchInThePage() {
        when(logRepository.findAfterSeq(0L, 50)).thenReturn(events(1, 7));

        FetchResult result = serviceWith(batchPolicy()).fetchEvents("S4", 1, 0, 50);

        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), seqs(result));
        assertEquals(6L, result.highWatermarkSeq());
    }

    /** A full page whose S4 tail is incomplete may continue past it: report the node position to ask again. */
    @Test void fullPageWithHeldBackS4TailReportsNodeHighWatermark() {
        when(logRepository.findAfterSeq(0L, 7)).thenReturn(events(1, 7));

        FetchResult result = serviceWith(batchPolicy()).fetchEvents("S4", 1, 0, 7);

        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), seqs(result));
        assertEquals(10L, result.highWatermarkSeq());
    }

    /** S4: an incomplete batch is not replayed; nothing is returned and the high watermark is after_seq. */
    @Test void policySelectingNothingReturnsAfterSeqAsHighWatermark() {
        when(logRepository.findAfterSeq(4L, 50)).thenReturn(events(5, 6));
        ReplicationFetchService service = serviceWith(policy((afterSeq, candidates) -> List.of(), "S4"));

        FetchResult result = service.fetchEvents("S4", 1, 4, 50);

        assertTrue(result.events().isEmpty());
        assertEquals(4L, result.highWatermarkSeq());
    }

    @Test void requesterWithoutPolicyGetsNothing() {
        when(logRepository.findAfterSeq(4L, 50)).thenReturn(events(5, 6));

        FetchResult result = serviceWith(new ImmediateReplicationPolicy()).fetchEvents("S3", 1, 4, 50);

        assertTrue(result.events().isEmpty());
        assertEquals(4L, result.highWatermarkSeq());
    }

    @Test void policyNotStartingRightAfterAfterSeqGetsNothing() {
        when(logRepository.findAfterSeq(4L, 50)).thenReturn(events(5, 6));
        ReplicationFetchService service = serviceWith(
                policy((afterSeq, candidates) -> List.of(candidates.get(1)), "S3"));

        FetchResult result = service.fetchEvents("S3", 1, 4, 50);

        assertTrue(result.events().isEmpty());
        assertEquals(4L, result.highWatermarkSeq());
    }

    private static BatchReplicationPolicy batchPolicy() {
        return new BatchReplicationPolicy(throughSeq -> List.of(), new EventCodec());
    }

    private static List<CommittedEvent> events(long fromSeq, long toSeq) {
        return LongStream.rangeClosed(fromSeq, toSeq)
                .mapToObj(seq -> new CommittedEvent(
                        new EventEnvelope(UUID.randomUUID(), 1, seq, EventType.STOCK_IN, UUID.randomUUID(), 1,
                                "{\"productCode\":\"P-01\",\"quantity\":1,\"voucherNo\":\"IN-1-" + seq + "\"}"),
                        NOW))
                .toList();
    }

    private static List<Long> seqs(FetchResult result) {
        return result.events().stream().map(EventEnvelope::seq).toList();
    }
}
