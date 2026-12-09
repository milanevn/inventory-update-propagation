package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/**
 * JDBC operations used during recovery: reading the node's local {@code operation_log} before
 * wiping (for the old-primary lost-updates list) and clearing all state tables before replay
 * (docs/thiet-ke.md, section 6 "Primary cũ quay lại" &amp; "Phục hồi dữ liệu").
 */
@Repository
public class RecoveryRepository {

    /** Deletion order respects foreign keys: children before parents. */
    static final List<String> TABLES_TO_CLEAR = List.of(
            "processed_requests",
            "operation_log",
            "stock_in",
            "stock_out",
            "inventory",
            "products",
            "replication_progress",
            "epoch_history");

    private static final RowMapper<EventEnvelope> EVENT_MAPPER = (rs, rowNum) -> new EventEnvelope(
            rs.getObject("event_id", UUID.class),
            rs.getLong("epoch"),
            rs.getLong("seq"),
            EventType.valueOf(rs.getString("operation_type")),
            rs.getObject("request_id", UUID.class),
            rs.getInt("schema_version"),
            rs.getString("payload"));

    private final JdbcTemplate jdbc;

    public RecoveryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns every event currently stored in local {@code operation_log}, ordered by {@code seq ASC}. */
    public List<EventEnvelope> findAllOperationLogEvents() {
        return jdbc.query("""
                SELECT event_id, epoch, seq, operation_type, request_id, schema_version, payload::text AS payload
                  FROM operation_log
                 ORDER BY seq ASC""", EVENT_MAPPER);
    }

    /** Deletes all business, log, cursor and epoch history rows inside the caller's transaction. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void clearAllDataForReplay() {
        for (String table : TABLES_TO_CLEAR) {
            jdbc.update("DELETE FROM " + table);
        }
    }
}
