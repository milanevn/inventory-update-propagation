package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CommittedEventTest {

    @Test void retainsEnvelopeAndCommitTimestamp() {
        EventEnvelope envelope = event();
        Instant committedAt = Instant.parse("2026-12-01T00:00:00Z");

        CommittedEvent committedEvent = new CommittedEvent(envelope, committedAt);

        assertEquals(envelope, committedEvent.envelope());
        assertEquals(committedAt, committedEvent.committedAt());
    }

    @Test void rejectsNullEnvelope() {
        assertThrows(NullPointerException.class, () -> new CommittedEvent(null, Instant.EPOCH));
    }

    @Test void rejectsNullCommitTimestamp() {
        assertThrows(NullPointerException.class, () -> new CommittedEvent(event(), null));
    }

    private static EventEnvelope event() {
        return new EventEnvelope(
                UUID.randomUUID(),
                1L,
                1L,
                EventType.CREATE_PRODUCT,
                UUID.randomUUID(),
                1,
                "{\"productCode\":\"P-1\",\"productName\":\"Item\",\"unit\":\"pcs\"}");
    }
}
