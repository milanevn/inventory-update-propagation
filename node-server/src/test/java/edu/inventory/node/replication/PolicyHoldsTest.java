package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.policy.BatchReplicationPolicy;
import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ReplicationPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A full page that a policy holds back is a warning only when waiting would not release it. */
class PolicyHoldsTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");

    /** S3-style: events committed just now, sent after the longest allowed delay (3600 s). */
    @Test void delayHoldIsOnlyByTime() {
        ReplicationPolicy delay = new ReplicationPolicy() {
            @Override
            public Set<String> destinationNodeIds() {
                return Set.of("S3");
            }

            @Override
            public List<CommittedEvent> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
                return candidates.stream()
                        .takeWhile(event -> !event.committedAt().plus(Duration.ofSeconds(3600)).isAfter(now))
                        .toList();
            }
        };

        assertTrue(delay.selectBatch(0, events(1, 3), NOW).isEmpty());
        assertTrue(PolicyHolds.heldOnlyByTime(delay, 0, events(1, 3), NOW));
    }

    /** S4: an incomplete batch (2 of the default 3) is not released by time. */
    @Test void incompleteBatchIsNotOnlyByTime() {
        BatchReplicationPolicy batch = new BatchReplicationPolicy(throughSeq -> List.of(), new EventCodec());

        assertFalse(PolicyHolds.heldOnlyByTime(batch, 0, events(1, 2), NOW));
    }

    private static List<CommittedEvent> events(long fromSeq, long toSeq) {
        return LongStream.rangeClosed(fromSeq, toSeq)
                .mapToObj(seq -> new CommittedEvent(
                        new EventEnvelope(UUID.randomUUID(), 1, seq, EventType.STOCK_IN, UUID.randomUUID(), 1,
                                "{\"productCode\":\"P-01\",\"quantity\":1,\"voucherNo\":\"IN-1-" + seq + "\"}"),
                        NOW))
                .toList();
    }
}
