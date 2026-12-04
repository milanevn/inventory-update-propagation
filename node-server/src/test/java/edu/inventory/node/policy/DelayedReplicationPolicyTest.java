package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DelayedReplicationPolicyTest {
    private static final Instant COMMITTED = Instant.parse("2026-12-01T00:00:00Z");
    private static final Instant NOW = COMMITTED.plusSeconds(5);
    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    @Test
    void usesDefaultFiveSecondDelayAndAllowsExactBoundaryAndLater() {
        DelayedReplicationPolicy policy = policy(List.of());

        assertTrue(policy.selectBatch(0, List.of(event(1, COMMITTED)), NOW.minusNanos(1)).isEmpty());
        assertEquals(List.of(1L), seqs(policy.selectBatch(0, List.of(event(1, COMMITTED)), NOW)));
        assertEquals(List.of(1L), seqs(policy.selectBatch(0, List.of(event(1, COMMITTED)), NOW.plusSeconds(1))));
    }

    @Test
    void appliesDelayChangeOnlyAfterItsSequenceAndUsesEachEffectiveValue() {
        DelayedReplicationPolicy policy = policy(List.of(
                DelayHistory.Entry.delay(2, 10),
                DelayHistory.Entry.delay(4, 0)));
        List<CommittedEvent> candidates = List.of(
                event(1, COMMITTED), event(2, COMMITTED), event(3, COMMITTED),
                event(4, COMMITTED), event(5, COMMITTED));

        assertEquals(List.of(1L, 2L), seqs(policy.selectBatch(0, candidates, COMMITTED.plusSeconds(6))));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L),
                seqs(policy.selectBatch(0, candidates, COMMITTED.plusSeconds(10))));
    }

    @Test
    void firstNotDueEventBlocksLaterEvents() {
        DelayedReplicationPolicy policy = policy(List.of(DelayHistory.Entry.delay(2, 20)));
        List<CommittedEvent> candidates = List.of(
                event(1, COMMITTED.plusSeconds(1)), event(2, COMMITTED), event(3, COMMITTED.plusSeconds(19)));

        assertTrue(policy.selectBatch(0, candidates, NOW).isEmpty());
    }

    @Test
    void stopsAtSequenceGapAndDoesNotReorderCandidates() {
        DelayedReplicationPolicy policy = policy(List.of());

        assertEquals(List.of(1L), seqs(policy.selectBatch(0,
                List.of(event(1, COMMITTED.minusSeconds(10)), event(3, COMMITTED.minusSeconds(10))), NOW)));
        assertTrue(policy.selectBatch(0,
                List.of(event(2, COMMITTED.minusSeconds(10)), event(1, COMMITTED.minusSeconds(10))), NOW).isEmpty());
    }

    @Test
    void capsBatchAtOneHundredContiguousEvents() {
        DelayedReplicationPolicy policy = policy(List.of());
        List<CommittedEvent> candidates = java.util.stream.LongStream.rangeClosed(1, 150)
                .mapToObj(seq -> event(seq, COMMITTED.minusSeconds(10))).toList();

        List<Long> result = seqs(policy.selectBatch(0, candidates, NOW));

        assertEquals(100, result.size());
        assertEquals(1L, result.getFirst());
        assertEquals(100L, result.getLast());
    }

    @Test
    void stopsBeforeEventsAffectedByInvalidPolicyHistory() {
        DelayedReplicationPolicy policy = policy(List.of(
                DelayHistory.Entry.invalid(2, "invalid policy payload")));
        List<CommittedEvent> candidates = List.of(
                event(1, COMMITTED.minusSeconds(10)), event(2, COMMITTED.minusSeconds(10)),
                event(3, COMMITTED.minusSeconds(10)), event(4, COMMITTED.minusSeconds(10)));

        assertEquals(List.of(1L), seqs(policy.selectBatch(0, candidates, NOW)));
    }

    @Test
    void dueNowUsesInjectedClockAndIsReusableForReplay() {
        DelayedReplicationPolicy policy = policy(List.of());
        List<CommittedEvent> candidates = List.of(event(1, COMMITTED.plusSeconds(1)));

        assertTrue(policy.selectDueNow(0, candidates).isEmpty());
        assertEquals(List.of(1L), seqs(policy.selectDue(0, candidates, NOW.plusSeconds(1))));
    }

    @Test
    void rejectsInvalidArguments() {
        DelayedReplicationPolicy policy = policy(List.of());

        assertThrows(IllegalArgumentException.class, () -> policy.selectBatch(-1, List.of(), NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, null, NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, List.of(), null));
    }

    private DelayedReplicationPolicy policy(List<DelayHistory.Entry> entries) {
        return new DelayedReplicationPolicy(before -> entries.stream()
                .filter(entry -> entry.seq() <= before).toList(), clock);
    }

    private static List<Long> seqs(List<CommittedEvent> events) {
        return events.stream().map(candidate -> candidate.envelope().seq()).toList();
    }

    private static CommittedEvent event(long seq, Instant committedAt) {
        return new CommittedEvent(new EventEnvelope(UUID.randomUUID(), 1, seq, EventType.CREATE_PRODUCT,
                UUID.randomUUID(), 1,
                "{\"productCode\":\"P-" + seq + "\",\"productName\":\"Item\",\"unit\":\"pcs\"}"),
                committedAt);
    }
}
