package edu.inventory.node.policy;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload;
import edu.inventory.node.core.PolicyParameter;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchReplicationPolicyTest {

    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");

    private final EventCodec codec = new EventCodec();
    private final MutablePolicyHistory history = new MutablePolicyHistory();
    private final BatchReplicationPolicy policy = new BatchReplicationPolicy(history, codec);

    @Test
    void selectsExactlyTheDefaultThreeBusinessEvents() {
        List<CommittedEvent> candidates = events(business(1), business(2), business(3), business(4));

        List<CommittedEvent> batch = select(0, candidates);

        assertBatch(batch, 1, 3);
    }

    @Test
    void returnsEmptyWhenFewerThanRequiredBusinessEventsExist() {
        assertEquals(List.of(), select(0, events(business(1), business(2))));
    }

    @Test
    void includesPolicyChangeBeforeEndWithoutCountingIt() {
        EventEnvelope change = policyEvent(2, PolicyParameter.DELAY_SECONDS, 30);
        history.add(change);

        List<CommittedEvent> batch = select(0, events(business(1), change, business(3), business(4)));

        assertBatch(batch, 1, 4);
        assertEquals(List.of(EventType.CREATE_PRODUCT, EventType.POLICY_CHANGE,
                EventType.CREATE_PRODUCT, EventType.CREATE_PRODUCT), types(batch));
    }

    @Test
    void includesEpochStartWithoutCountingIt() {
        List<CommittedEvent> batch = select(0, events(business(1), epoch(2), business(3), business(4)));

        assertBatch(batch, 1, 4);
        assertEquals(EventType.EPOCH_START, batch.get(1).envelope().type());
    }

    @Test
    void endsExactlyAtNthBusinessEvent() {
        List<CommittedEvent> batch = select(0, events(business(1), epoch(2), business(3), epoch(4), business(5)));

        assertBatch(batch, 1, 5);
        assertEquals(EventType.EPOCH_START, batch.get(1).envelope().type());
    }

    @Test
    void doesNotIncludeNextBusinessEventOrFollowingSystemEvent() {
        List<CommittedEvent> batch = select(0, events(business(1), business(2), business(3), business(4), epoch(5)));

        assertBatch(batch, 1, 3);
    }

    @Test
    void startsAtCursorPlusOne() {
        List<CommittedEvent> batch = select(7, eventsAt(8, business(8), business(9), business(10), business(11)));

        assertBatch(batch, 8, 10);
    }

    @Test
    void doesNotSkipGapBeforeCompletingBatch() {
        List<CommittedEvent> candidates = List.of(committed(1, business(1)), committed(2, business(2)),
                committed(4, business(4)), committed(5, business(5)));

        assertEquals(List.of(), select(0, candidates));
    }

    @Test
    void sameCursorAndHistoryAlwaysProduceSameBatch() {
        List<CommittedEvent> candidates = events(business(1), epoch(2), business(3), business(4), business(5));

        assertEquals(select(0, candidates), select(0, candidates));
    }

    @Test
    void usesDefaultBatchSizeWhenNoEarlierPolicyChangeExists() {
        assertBatch(select(0, events(business(1), business(2), business(3))), 1, 3);
    }

    @Test
    void appliesBatchSizeChangeBeforeFirstBusinessEvent() {
        EventEnvelope change = policyEvent(1, PolicyParameter.BATCH_SIZE, 2);
        history.add(change);

        List<CommittedEvent> batch = select(0, events(change, business(2), business(3), business(4)));

        assertBatch(batch, 1, 3);
    }

    @Test
    void appliesPolicyChangeAlreadyBeforeDestinationCursor() {
        history.add(policyEvent(2, PolicyParameter.BATCH_SIZE, 2));

        List<CommittedEvent> batch = select(2, eventsAt(3, business(3), business(4), business(5)));

        assertBatch(batch, 3, 4);
    }

    @Test
    void changeAfterFirstBusinessOnlyAffectsNextBatch() {
        EventEnvelope change = policyEvent(2, PolicyParameter.BATCH_SIZE, 1);
        history.add(change);
        List<CommittedEvent> candidates = events(business(1), change, business(3), business(4), business(5));

        List<CommittedEvent> first = select(0, candidates);
        assertBatch(first, 1, 4);
        assertBatch(select(4, candidates.subList(4, 5)), 5, 5);
    }

    @Test
    void appliesMostRecentBatchSizeChangeBeforeFirstBusiness() {
        EventEnvelope first = policyEvent(1, PolicyParameter.BATCH_SIZE, 5);
        EventEnvelope latest = policyEvent(2, PolicyParameter.BATCH_SIZE, 2);
        history.add(first);
        history.add(latest);

        List<CommittedEvent> batch = select(0, events(first, latest, business(3), business(4), business(5)));

        assertBatch(batch, 1, 4);
    }

    @Test
    void delayChangeDoesNotChangeBatchSize() {
        EventEnvelope change = policyEvent(1, PolicyParameter.DELAY_SECONDS, 99);
        history.add(change);

        assertBatch(select(0, events(change, business(2), business(3), business(4))), 1, 4);
    }

    @Test
    void supportsBatchSizeOne() {
        EventEnvelope change = policyEvent(1, PolicyParameter.BATCH_SIZE, 1);
        history.add(change);

        assertBatch(select(0, events(change, business(2), business(3))), 1, 2);
    }

    @Test
    void supportsBatchSizeOneHundred() {
        EventEnvelope change = policyEvent(1, PolicyParameter.BATCH_SIZE, 100);
        history.add(change);
        List<Object> payloads = new ArrayList<>();
        payloads.add(change);
        for (int seq = 2; seq <= 101; seq++) payloads.add(business(seq));

        List<CommittedEvent> batch = select(0, events(payloads.toArray()));

        assertBatch(batch, 1, 101);
        assertEquals(101, batch.size());
    }

    @Test
    void failsSafeOnMalformedPolicyPayload() {
        EventEnvelope invalid = envelope(1, EventType.POLICY_CHANGE, "{bad json");
        history.add(invalid);

        assertEquals(List.of(), select(0, events(invalid, business(2), business(3), business(4))));
    }

    @Test
    void failsSafeOnInvalidPolicyValue() {
        EventEnvelope invalid = envelope(1, EventType.POLICY_CHANGE,
                "{\"parameter\":\"BATCH_SIZE\",\"newValue\":101,\"configurationVersion\":2}");
        history.add(invalid);

        assertEquals(List.of(), select(0, events(invalid, business(2), business(3), business(4))));
    }

    @Test
    void failsSafeOnMalformedPolicyChangeBetweenBusinessEvents() {
        EventEnvelope invalid = envelope(2, EventType.POLICY_CHANGE,
                "{\"parameter\":\"BATCH_SIZE\",\"newValue\":101,\"configurationVersion\":2}");
        history.add(invalid);

        assertEquals(List.of(), select(0, events(business(1), invalid, business(3), business(4))));
    }

    @Test
    void failsSafeOnUnsupportedPolicySchemaVersionAndLogsEventDetails() {
        EventEnvelope invalid = new EventEnvelope(UUID.randomUUID(), 1, 1, EventType.POLICY_CHANGE,
                UUID.randomUUID(), 2,
                "{\"parameter\":\"BATCH_SIZE\",\"newValue\":2,\"configurationVersion\":2}");
        history.add(invalid);
        Logger logger = (Logger) LoggerFactory.getLogger(BatchReplicationPolicy.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        List<CommittedEvent> batch;
        try {
            batch = select(0, events(invalid, business(2), business(3), business(4)));
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }

        assertEquals(List.of(), batch);
        assertEquals(1, appender.list.size());
        String message = appender.list.getFirst().getFormattedMessage();
        assertTrue(message.contains("seq=1"), message);
        assertTrue(message.contains("event_id=" + invalid.eventId()), message);
        assertTrue(message.contains("Unsupported schema_version 2"), message);
    }

    @Test
    void allowsMoreThanOneHundredTotalEventsWhenBusinessCountIsWithinBatchSize() {
        EventEnvelope change = policyEvent(1, PolicyParameter.BATCH_SIZE, 2);
        List<EventPayload> payloads = new ArrayList<>();
        for (int seq = 2; seq <= 104; seq++) {
            payloads.add(seq == 2 || seq == 104
                    ? new EventPayload.ProductCreated("P-" + seq, "Item", "pcs")
                    : new EventPayload.EpochStarted("S2", "S2"));
        }
        history.add(change);

        List<Object> mixed = new ArrayList<>();
        mixed.add(change);
        mixed.addAll(payloads);
        List<CommittedEvent> batch = select(0, events(mixed.toArray()));

        assertBatch(batch, 1, 104);
        assertEquals(104, batch.size());
    }

    @Test
    void rejectsInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> policy.selectBatch(-1, List.of(), NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, null, NOW));
        assertThrows(NullPointerException.class, () -> policy.selectBatch(0, List.of(), null));
    }

    private List<CommittedEvent> select(long afterSeq, List<CommittedEvent> candidates) {
        return policy.selectBatch(afterSeq, candidates, NOW);
    }

    private List<CommittedEvent> events(Object... contents) {
        List<CommittedEvent> events = new ArrayList<>();
        for (int index = 0; index < contents.length; index++) {
            Object content = contents[index];
            if (content instanceof EventEnvelope envelope) {
                events.add(new CommittedEvent(envelope, NOW));
            } else if (content instanceof EventPayload payload) {
                long seq = index + 1L;
                EventEnvelope envelope = codec.envelope(UUID.randomUUID(), 1, seq,
                        payload.type() == EventType.EPOCH_START ? null : UUID.randomUUID(), payload);
                events.add(new CommittedEvent(envelope, NOW));
            } else {
                throw new IllegalArgumentException("Unsupported test event " + content);
            }
        }
        return events;
    }

    private List<CommittedEvent> eventsAt(long firstSeq, EventPayload... payloads) {
        List<CommittedEvent> events = new ArrayList<>();
        for (int index = 0; index < payloads.length; index++) {
            EventPayload payload = payloads[index];
            long seq = firstSeq + index;
            EventEnvelope envelope = codec.envelope(UUID.randomUUID(), 1, seq,
                    payload.type() == EventType.EPOCH_START ? null : UUID.randomUUID(), payload);
            events.add(new CommittedEvent(envelope, NOW));
        }
        return events;
    }

    private CommittedEvent committed(long seq, EventPayload payload) {
        EventEnvelope envelope = codec.envelope(UUID.randomUUID(), 1, seq,
                payload.type() == EventType.EPOCH_START ? null : UUID.randomUUID(), payload);
        return new CommittedEvent(envelope, NOW);
    }

    private EventPayload business(long seq) {
        return new EventPayload.ProductCreated("P-" + seq, "Item", "pcs");
    }

    private EventPayload epoch(long seq) {
        return new EventPayload.EpochStarted("S2", "S2");
    }

    private EventEnvelope policyEvent(long seq, PolicyParameter parameter, int value) {
        return codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(),
                new EventPayload.PolicyChanged(parameter, value, Math.max(2, seq + 1)));
    }

    private EventEnvelope envelope(long seq, EventType type, String json) {
        return new EventEnvelope(UUID.randomUUID(), 1, seq, type, UUID.randomUUID(), 1, json);
    }

    private static void assertBatch(List<CommittedEvent> batch, long firstSeq, long lastSeq) {
        assertEquals(firstSeq, batch.getFirst().envelope().seq());
        assertEquals(lastSeq, batch.getLast().envelope().seq());
        assertEquals(lastSeq - firstSeq + 1, batch.size());
    }

    private static List<EventType> types(List<CommittedEvent> events) {
        return events.stream().map(event -> event.envelope().type()).toList();
    }

    private final class MutablePolicyHistory implements PolicyHistoryReader {
        private final List<EventEnvelope> events = new ArrayList<>();

        void add(EventEnvelope event) {
            events.add(event);
            events.sort((left, right) -> Long.compare(left.seq(), right.seq()));
        }

        @Override
        public List<EventEnvelope> findPolicyChangesThrough(long throughSeq) {
            return events.stream().filter(event -> event.seq() <= throughSeq).toList();
        }
    }
}
