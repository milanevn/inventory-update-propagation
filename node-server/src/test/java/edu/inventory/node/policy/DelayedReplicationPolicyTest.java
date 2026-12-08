package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.PolicyChanged;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.PolicyParameter;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DelayedReplicationPolicyTest {
    private static final Instant COMMITTED = Instant.parse("2026-12-01T00:00:00Z");
    private static final Instant NOW = COMMITTED.plusSeconds(5);
    private final EventCodec codec = new EventCodec();

    @Test
    void usesDefaultFiveSecondDelayAndAllowsExactBoundaryAndLater() {
        DelayedReplicationPolicy policy = policy(List.of());
        List<CommittedEvent> candidates = List.of(event(1, COMMITTED));

        assertTrue(policy.selectBatch(0, candidates, NOW.minusNanos(1)).isEmpty());
        assertEquals(List.of(1L), seqs(policy.selectBatch(0, candidates, NOW)));
        assertEquals(List.of(1L), seqs(policy.selectBatch(0, candidates, NOW.plusSeconds(1))));
    }

    @Test
    void appliesPolicyChangesOnlyToEventsAfterTheirSequence() {
        List<CommittedEvent> candidates = List.of(
                event(1, COMMITTED), policyEvent(2, 10, COMMITTED), event(3, COMMITTED),
                policyEvent(4, 0, COMMITTED), event(5, COMMITTED));
        DelayedReplicationPolicy policy = policy(candidates.stream()
                .map(CommittedEvent::envelope).filter(e -> e.type() == edu.inventory.domain.EventType.POLICY_CHANGE)
                .toList());

        assertEquals(List.of(1L, 2L), seqs(policy.selectBatch(0, candidates, COMMITTED.plusSeconds(6))));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L),
                seqs(policy.selectBatch(0, candidates, COMMITTED.plusSeconds(10))));
    }

    @Test
    void reducingDelayDoesNotLetNewDueEventsPassAnOlderNotDueEvent() {
        List<CommittedEvent> candidates = List.of(
                policyEvent(1, 30, COMMITTED), event(2, COMMITTED),
                policyEvent(3, 5, COMMITTED), event(4, COMMITTED));
        DelayedReplicationPolicy policy = policy(candidates.stream()
                .map(CommittedEvent::envelope)
                .filter(event -> event.type() == EventType.POLICY_CHANGE).toList());

        assertEquals(List.of(1L), seqs(policy.selectBatch(0, candidates, COMMITTED.plusSeconds(6))));
        assertEquals(List.of(1L, 2L, 3L, 4L), seqs(policy.selectBatch(0, candidates, COMMITTED.plusSeconds(30))));
    }

    @Test
    void firstNotDueEventBlocksLaterEvents() {
        DelayedReplicationPolicy policy = policy(List.of());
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
    void returnsAllContiguousDueCandidatesWithoutApplyingTransportBatchLimit() {
        DelayedReplicationPolicy policy = policy(List.of());
        List<CommittedEvent> candidates = java.util.stream.LongStream.rangeClosed(1, 150)
                .mapToObj(seq -> event(seq, COMMITTED.minusSeconds(10))).toList();

        List<Long> result = seqs(policy.selectBatch(0, candidates, NOW));

        assertEquals(150, result.size());
        assertEquals(1L, result.getFirst());
        assertEquals(150L, result.getLast());
    }

    @Test
    void stopsSafelyWhenPolicyHistoryCannotBeDecoded() {
        EventEnvelope malformed = policyEnvelope(2, "{\"unexpected\":true}");
        DelayedReplicationPolicy policy = policy(List.of(malformed));
        List<CommittedEvent> candidates = List.of(
                event(1, COMMITTED.minusSeconds(10)),
                new CommittedEvent(malformed, COMMITTED.minusSeconds(10)),
                event(3, COMMITTED.minusSeconds(10)));

        assertTrue(policy.selectBatch(0, candidates, NOW).isEmpty());
    }

    @Test
    void stopsSafelyWhenPolicySchemaVersionIsUnsupported() {
        EventEnvelope unsupported = policyEvent(2, 10, COMMITTED).envelope();
        EventEnvelope badSchema = new EventEnvelope(unsupported.eventId(), unsupported.epoch(), unsupported.seq(),
                unsupported.type(), unsupported.requestId(), EventCodec.SCHEMA_VERSION + 1, unsupported.payloadJson());
        DelayedReplicationPolicy policy = policy(List.of(badSchema));
        List<CommittedEvent> candidates = List.of(
                event(1, COMMITTED.minusSeconds(10)), new CommittedEvent(badSchema, COMMITTED),
                event(3, COMMITTED.minusSeconds(10)));

        assertTrue(policy.selectBatch(0, candidates, NOW).isEmpty());
    }

    @Test
    void aNewPolicyInstanceReconstructsDelayFromDurablePolicyHistory() {
        List<EventEnvelope> durableHistory = new ArrayList<>();
        List<CommittedEvent> candidates = List.of(event(3, COMMITTED));
        DelayedReplicationPolicy beforePolicyChange = policy(durableHistory);
        assertEquals(List.of(3L), seqs(beforePolicyChange.selectBatch(2, candidates, NOW.plusSeconds(1))));

        durableHistory.add(policyEvent(2, 10, COMMITTED).envelope());
        DelayedReplicationPolicy restartedPolicy = policy(durableHistory);

        assertTrue(restartedPolicy.selectBatch(2, candidates, NOW.plusSeconds(1)).isEmpty());
        assertEquals(List.of(3L), seqs(restartedPolicy.selectBatch(2, candidates, COMMITTED.plusSeconds(10))));
    }

    @Test
    void rejectsInvalidArguments() {
        DelayedReplicationPolicy policy = policy(List.of());

        assertThrows(IllegalArgumentException.class, () -> policy.selectBatch(-1, List.of(), NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, null, NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, List.of(), null));
    }

    private DelayedReplicationPolicy policy(List<EventEnvelope> events) {
        return new DelayedReplicationPolicy(throughSeq -> events.stream()
                .filter(event -> event.seq() <= throughSeq).toList(), codec);
    }

    private static List<Long> seqs(List<CommittedEvent> events) {
        return events.stream().map(candidate -> candidate.envelope().seq()).toList();
    }

    private CommittedEvent event(long seq, Instant committedAt) {
        EventEnvelope envelope = codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(),
                new ProductCreated("P-" + seq, "Item", "pcs"));
        return new CommittedEvent(envelope, committedAt);
    }

    private CommittedEvent policyEvent(long seq, int delaySeconds, Instant committedAt) {
        EventEnvelope envelope = codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(),
                new PolicyChanged(PolicyParameter.DELAY_SECONDS, delaySeconds, seq + 1));
        return new CommittedEvent(envelope, committedAt);
    }

    private EventEnvelope policyEnvelope(long seq, String payload) {
        return new EventEnvelope(UUID.randomUUID(), 1, seq, EventType.POLICY_CHANGE,
                UUID.randomUUID(), EventCodec.SCHEMA_VERSION, payload);
    }
}
