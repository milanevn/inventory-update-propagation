package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.policy.CommittedEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Read queries on {@code operation_log} used by the replication package (content comparison on
 * duplicate/overlapping batches, duplicate {@code event_id} detection, destination cursor shipping,
 * and later replay).
 */
@Repository
public class ReplicationLogRepository {

    private static final RowMapper<EventEnvelope> EVENT_MAPPER = (rs, rowNum) -> new EventEnvelope(
            rs.getObject("event_id", UUID.class),
            rs.getLong("epoch"),
            rs.getLong("seq"),
            EventType.valueOf(rs.getString("operation_type")),
            rs.getObject("request_id", UUID.class),
            rs.getInt("schema_version"),
            rs.getString("payload"));

    private static final RowMapper<CommittedEvent> COMMITTED_EVENT_MAPPER = (rs, rowNum) -> new CommittedEvent(
            EVENT_MAPPER.mapRow(rs, rowNum),
            rs.getObject("committed_at", OffsetDateTime.class).toInstant());

    private final JdbcTemplate jdbc;

    public ReplicationLogRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Reads up to {@code limit} committed events with {@code seq > afterSeq} in ascending {@code seq}
     * order (uses the unique index on {@code operation_log(seq)}).
     */
    public List<CommittedEvent> findAfterSeq(long afterSeq, int limit) {
        if (afterSeq < 0) {
            throw new IllegalArgumentException("afterSeq must be >= 0: " + afterSeq);
        }
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1: " + limit);
        }
        return jdbc.query("""
                SELECT event_id, epoch, seq, operation_type, request_id, schema_version,
                       payload::text AS payload, committed_at
                  FROM operation_log
                 WHERE seq > ?
                 ORDER BY seq ASC
                 LIMIT ?""", COMMITTED_EVENT_MAPPER, afterSeq, limit);
    }

    /**
     * Returns stored events with {@code fromSeq <= seq <= toSeq}, keyed by {@code seq} in ascending order.
     */
    public Map<Long, EventEnvelope> findBySeqRange(long fromSeq, long toSeq) {
        if (fromSeq > toSeq) {
            return Map.of();
        }
        List<EventEnvelope> rows = jdbc.query("""
                SELECT event_id, epoch, seq, operation_type, request_id, schema_version, payload::text AS payload
                  FROM operation_log
                 WHERE seq BETWEEN ? AND ?
                 ORDER BY seq ASC""", EVENT_MAPPER, fromSeq, toSeq);
        Map<Long, EventEnvelope> bySeq = new LinkedHashMap<>();
        for (EventEnvelope event : rows) {
            bySeq.put(event.seq(), event);
        }
        return bySeq;
    }

    /**
     * Returns the stored {@code seq} for each {@code event_id} in {@code eventIds} that already exists
     * in {@code operation_log}.
     */
    public Map<UUID, Long> findSeqByEventIds(Collection<UUID> eventIds) {
        if (eventIds == null || eventIds.isEmpty()) {
            return Map.of();
        }
        String placeholders = String.join(", ", Collections.nCopies(eventIds.size(), "?"));
        Map<UUID, Long> byEventId = new LinkedHashMap<>();
        jdbc.query("SELECT event_id, seq FROM operation_log WHERE event_id IN (" + placeholders + ")",
                rs -> {
                    byEventId.put(rs.getObject("event_id", UUID.class), rs.getLong("seq"));
                },
                eventIds.toArray());
        return byEventId;
    }

    /**
     * Reads the route of {@code epoch} from {@code epoch_history}, written when this node applied that
     * epoch's {@code EPOCH_START}. Epoch 1 has no row (its route is built in, see
     * {@link EpochRoute#EPOCH_ONE}), so it returns empty for epoch 1.
     */
    public Optional<EpochRoute> findEpochRoute(long epoch) {
        if (epoch < 1) {
            throw new IllegalArgumentException("epoch must be >= 1: " + epoch);
        }
        List<EpochRoute> rows = jdbc.query("""
                SELECT epoch, start_seq, s4_source_node
                  FROM epoch_history
                 WHERE epoch = ?""",
                (rs, rowNum) -> new EpochRoute(
                        rs.getLong("epoch"),
                        rs.getLong("start_seq"),
                        rs.getString("s4_source_node")),
                epoch);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }
}
