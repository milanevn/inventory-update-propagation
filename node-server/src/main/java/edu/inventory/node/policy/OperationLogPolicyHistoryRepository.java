package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

/** Reads durable policy history directly from this node's operation log. */
@Repository
public class OperationLogPolicyHistoryRepository implements PolicyHistoryReader {

    private static final RowMapper<EventEnvelope> EVENT_MAPPER = (rs, rowNum) -> new EventEnvelope(
            rs.getObject("event_id", UUID.class), rs.getLong("epoch"), rs.getLong("seq"),
            EventType.valueOf(rs.getString("operation_type")), rs.getObject("request_id", UUID.class),
            rs.getInt("schema_version"), rs.getString("payload"));

    private final JdbcTemplate jdbc;

    public OperationLogPolicyHistoryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<EventEnvelope> findPolicyChangesThrough(long throughSeq) {
        return jdbc.query("""
                SELECT event_id, epoch, seq, operation_type, request_id, schema_version, payload::text AS payload
                  FROM operation_log
                 WHERE operation_type = 'POLICY_CHANGE' AND seq <= ?
                 ORDER BY seq ASC
                """, EVENT_MAPPER, throughSeq);
    }
}
