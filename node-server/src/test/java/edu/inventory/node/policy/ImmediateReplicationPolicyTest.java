package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ImmediateReplicationPolicyTest {

    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");

    private final ImmediateReplicationPolicy policy = new ImmediateReplicationPolicy();

    @Test void returnsEmptyListWhenNoCandidatesExist() {
        assertTrue(policy.selectBatch(0, List.of(), NOW).isEmpty());
    }

    @Test void selectsSingleContiguousEventImmediately() {
        List<EventEnvelope> batch = policy.selectBatch(10, List.of(event(11)), NOW);

        assertEquals(List.of(11L), batch.stream().map(EventEnvelope::seq).toList());
    }

    @Test void selectsExactly100ContiguousEvents() {
        List<EventEnvelope> batch = policy.selectBatch(0, eventsFromSeq(1, 100), NOW);

        assertEquals(100, batch.size());
        assertEquals(1L, batch.getFirst().seq());
        assertEquals(100L, batch.getLast().seq());
    }

    @Test void selectsUpTo100ContiguousEventsInAscendingSeqOrder() {
        List<CommittedEvent> candidates = eventsFromSeq(1, 150);

        List<EventEnvelope> firstBatch = policy.selectBatch(0, candidates, NOW);
        assertEquals(100, firstBatch.size());
        assertEquals(1L, firstBatch.getFirst().seq());
        assertEquals(100L, firstBatch.getLast().seq());

        List<EventEnvelope> secondBatch = policy.selectBatch(100, candidates.subList(100, candidates.size()), NOW);
        assertEquals(50, secondBatch.size());
        assertEquals(101L, secondBatch.getFirst().seq());
        assertEquals(150L, secondBatch.getLast().seq());
    }

    @Test void neverSkipsEventWhenFirstCandidateDoesNotFollowCursor() {
        List<CommittedEvent> candidates = List.of(event(12), event(13));

        List<EventEnvelope> batch = policy.selectBatch(10, candidates, NOW);

        assertTrue(batch.isEmpty());
    }

    @Test void doesNotReturnCandidatesAtOrBeforeDestinationCursor() {
        List<CommittedEvent> candidates = List.of(event(9), event(10), event(11));

        List<EventEnvelope> batch = policy.selectBatch(10, candidates, NOW);

        assertTrue(batch.isEmpty());
    }

    @Test void stopsBeforeAnySequenceGapToAvoidCreatingHoles() {
        List<CommittedEvent> candidates = List.of(event(11), event(12), event(14), event(15));

        List<EventEnvelope> batch = policy.selectBatch(10, candidates, NOW);

        assertEquals(List.of(11L, 12L), batch.stream().map(EventEnvelope::seq).toList());
    }

    @Test void stopsAtFirstOutOfOrderCandidateWithoutSortingOrSkipping() {
        List<CommittedEvent> candidates = List.of(event(11), event(13), event(12));

        List<EventEnvelope> batch = policy.selectBatch(10, candidates, NOW);

        assertEquals(List.of(11L), batch.stream().map(EventEnvelope::seq).toList());
    }

    @Test void immediatePolicySelectsEventsRegardlessOfNow() {
        List<CommittedEvent> candidates = List.of(event(1), event(2));

        List<EventEnvelope> batch = policy.selectBatch(0, candidates, Instant.MIN);

        assertEquals(List.of(1L, 2L), batch.stream().map(EventEnvelope::seq).toList());
    }

    @Test void rejectsInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> policy.selectBatch(-1, List.of(), NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, null, NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, List.of(), null));
    }

    private static List<CommittedEvent> eventsFromSeq(long startSeq, int count) {
        List<CommittedEvent> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(event(startSeq + i));
        }
        return list;
    }

    private static CommittedEvent event(long seq) {
        EventEnvelope envelope = new EventEnvelope(
                UUID.randomUUID(),
                1L,
                seq,
                EventType.CREATE_PRODUCT,
                UUID.randomUUID(),
                1,
                "{\"productCode\":\"P-" + seq + "\",\"productName\":\"Item\",\"unit\":\"pcs\"}");
        return new CommittedEvent(envelope, NOW);
    }
}
