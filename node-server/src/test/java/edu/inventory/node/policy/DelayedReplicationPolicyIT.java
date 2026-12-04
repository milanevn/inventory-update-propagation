package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.PolicyChanged;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Spring Boot + PostgreSQL coverage for S1-to-S3 with delaySeconds=5, durable policy history, and
 * restart re-evaluation (TV3-02). The acceptance scenario ID is not defined in CONTRIBUTING.md.
 */
class DelayedReplicationPolicyIT extends AbstractNodeIT {
    private static final Instant START = Instant.parse("2026-12-01T00:00:00Z");

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;
    @Autowired PolicyHistoryReader policyHistory;
    @Autowired DelayedReplicationPolicy policy;

    static Clock simulatedClock() {
        return new MutableClock(START, ZoneOffset.UTC);
    }

    @BeforeEach
    void prepareRows() {
        cleanRows();
        ((MutableClock) clock).setInstant(START);
    }

    @AfterEach
    void cleanRows() {
        jdbc.update("DELETE FROM processed_requests WHERE event_id IN (SELECT event_id FROM operation_log WHERE seq BETWEEN 1 AND 20)");
        jdbc.update("DELETE FROM operation_log WHERE seq BETWEEN 1 AND 20");
        jdbc.update("DELETE FROM replication_progress WHERE peer_id = 'S3'");
    }

    @Test
    void readsCommittedAtPolicyHistoryAndReevaluatesAfterCursorRestart() {
        insertEvent(1, new ProductCreated("P-1", "Item", "pcs"), START);
        insertEvent(2, new PolicyChanged(PolicyParameter.DELAY_SECONDS, 10, 2), START);
        insertEvent(3, new ProductCreated("P-3", "Item", "pcs"), START);
        insertEvent(4, new PolicyChanged(PolicyParameter.DELAY_SECONDS, 0, 3), START);
        insertEvent(5, new ProductCreated("P-5", "Item", "pcs"), START);
        jdbc.update("INSERT INTO replication_progress(peer_id, last_acked_seq) VALUES ('S3', 0) "
                + "ON CONFLICT (peer_id) DO UPDATE SET last_acked_seq = 0");

        List<CommittedEvent> all = readAfter(0);
        assertEquals(START, all.getFirst().committedAt());
        assertEquals(List.of(2L, 4L), policyHistory.findPolicyChangesThrough(5).stream()
                .map(EventEnvelope::seq).toList());

        ((MutableClock) clock).advance(Duration.ofSeconds(6));
        assertEquals(List.of(1L, 2L), seqs(policy.selectBatch(0, all, clock.instant())));
        jdbc.update("UPDATE replication_progress SET last_acked_seq = 2 WHERE peer_id = 'S3'");

        // A fresh policy instance has no in-memory schedule; it reconstructs eligibility from PostgreSQL.
        DelayedReplicationPolicy restartedPolicy = new DelayedReplicationPolicy(policyHistory, codec);
        long cursor = jdbc.queryForObject("SELECT last_acked_seq FROM replication_progress WHERE peer_id = 'S3'", Long.class);
        assertEquals(2L, cursor);
        assertTrue(restartedPolicy.selectBatch(cursor, readAfter(cursor), clock.instant()).isEmpty());

        ((MutableClock) clock).advance(Duration.ofSeconds(4));
        assertEquals(List.of(3L, 4L, 5L),
                seqs(restartedPolicy.selectBatch(cursor, readAfter(cursor), clock.instant())));
    }

    @Test
    void malformedPolicyPayloadCreatesBarrierForLaterEvents() {
        insertEvent(1, new ProductCreated("P-1", "Item", "pcs"), START);
        EventEnvelope malformed = new EventEnvelope(UUID.randomUUID(), 1, 2, EventType.POLICY_CHANGE,
                UUID.randomUUID(), EventCodec.SCHEMA_VERSION, "{\"unexpected\":true}");
        insertEnvelope(malformed, START);
        insertEvent(3, new ProductCreated("P-3", "Item", "pcs"), START);

        ((MutableClock) clock).advance(Duration.ofSeconds(6));
        assertTrue(policy.selectBatch(0, readAfter(0), clock.instant()).isEmpty());
    }

    @Test
    void unsupportedPolicySchemaVersionBlocksTheBatch() {
        insertEvent(1, new ProductCreated("P-1", "Item", "pcs"), START);
        EventEnvelope validPolicy = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new PolicyChanged(PolicyParameter.DELAY_SECONDS, 10, 2));
        EventEnvelope unsupportedSchema = new EventEnvelope(validPolicy.eventId(), validPolicy.epoch(),
                validPolicy.seq(), validPolicy.type(), validPolicy.requestId(), EventCodec.SCHEMA_VERSION + 1,
                validPolicy.payloadJson());
        insertEnvelope(unsupportedSchema, START);
        insertEvent(3, new ProductCreated("P-3", "Item", "pcs"), START);

        ((MutableClock) clock).advance(Duration.ofSeconds(6));
        assertTrue(policy.selectBatch(0, readAfter(0), clock.instant()).isEmpty());
    }

    private void insertEvent(long seq, edu.inventory.node.core.EventPayload payload, Instant committedAt) {
        EventEnvelope event = codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(), payload);
        insertEnvelope(event, committedAt);
    }

    private void insertEnvelope(EventEnvelope event, Instant committedAt) {
        jdbc.update("""
                INSERT INTO operation_log
                  (event_id, epoch, seq, operation_type, payload, request_id, schema_version, committed_at)
                VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, ?, ?)
                """, event.eventId(), event.epoch(), event.seq(), event.type().name(), event.payloadJson(),
                event.requestId(), event.schemaVersion(), OffsetDateTime.ofInstant(committedAt, ZoneOffset.UTC));
    }

    private List<CommittedEvent> readAfter(long afterSeq) {
        return jdbc.query("""
                SELECT event_id, epoch, seq, operation_type, request_id, schema_version,
                       payload::text AS payload, committed_at
                  FROM operation_log WHERE seq > ? ORDER BY seq
                """, (rs, row) -> new CommittedEvent(new EventEnvelope(
                rs.getObject("event_id", UUID.class), rs.getLong("epoch"), rs.getLong("seq"),
                EventType.valueOf(rs.getString("operation_type")), rs.getObject("request_id", UUID.class),
                rs.getInt("schema_version"), rs.getString("payload")),
                rs.getObject("committed_at", OffsetDateTime.class).toInstant()), afterSeq);
    }

    private static List<Long> seqs(List<CommittedEvent> events) {
        return events.stream().map(candidate -> candidate.envelope().seq()).toList();
    }
}
