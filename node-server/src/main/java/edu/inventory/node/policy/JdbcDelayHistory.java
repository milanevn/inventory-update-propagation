package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.PolicyChanged;
import edu.inventory.node.core.PolicyParameter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Reads and decodes policy changes from {@code operation_log}; no schedule is persisted. */
@Repository
public class JdbcDelayHistory implements DelayHistory {
    private static final Logger log = LoggerFactory.getLogger(JdbcDelayHistory.class);

    private static final RowMapper<EventEnvelope> MAPPER = (rs, rowNum) -> new EventEnvelope(
            rs.getObject("event_id", UUID.class), rs.getLong("epoch"), rs.getLong("seq"),
            EventType.valueOf(rs.getString("operation_type")), rs.getObject("request_id", UUID.class),
            rs.getInt("schema_version"), rs.getString("payload"));

    private final JdbcTemplate jdbc;
    private final EventCodec codec;

    public JdbcDelayHistory(JdbcTemplate jdbc, EventCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @Override
    public List<Entry> findThrough(long throughSeq) {
        if (throughSeq < 1) throw new IllegalArgumentException("throughSeq must be >= 1: " + throughSeq);
        List<EventEnvelope> changes = jdbc.query("""
                SELECT event_id, epoch, seq, operation_type, request_id, schema_version,
                       payload::text AS payload
                  FROM operation_log
                 WHERE operation_type = 'POLICY_CHANGE' AND seq <= ?
                 ORDER BY seq ASC""", MAPPER, throughSeq);
        List<Entry> entries = new ArrayList<>();
        for (EventEnvelope change : changes) {
            try {
                if (!(codec.payload(change) instanceof PolicyChanged policyChange)) {
                    entries.add(invalid(change, "POLICY_CHANGE decoded to an unexpected payload"));
                } else if (policyChange.parameter() == PolicyParameter.DELAY_SECONDS) {
                    entries.add(Entry.delay(change.seq(), policyChange.newValue()));
                }
            } catch (RuntimeException e) {
                entries.add(invalid(change, e.getMessage()));
            }
        }
        return List.copyOf(entries);
    }

    private static Entry invalid(EventEnvelope event, String reason) {
        String message = reason == null ? "invalid policy payload" : reason;
        log.error("Invalid POLICY_CHANGE in operation_log seq={} event_id={} reason={}",
                event.seq(), event.eventId(), message);
        return Entry.invalid(event.seq(), message);
    }
}
