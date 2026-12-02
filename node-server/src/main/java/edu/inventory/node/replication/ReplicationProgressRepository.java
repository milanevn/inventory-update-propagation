package edu.inventory.node.replication;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Locale;

/**
 * JDBC access to {@code replication_progress}: one cursor row ({@code last_acked_seq}) and retry
 * state per destination peer (docs/thiet-ke.md, section 3 and decisions 12, 17).
 */
@Repository
public class ReplicationProgressRepository {

    private final JdbcTemplate jdbc;

    public ReplicationProgressRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns the acknowledged cursor of {@code peerId}, or {@code 0} if no ACK has been recorded yet. */
    public long findLastAckedSeq(String peerId) {
        String id = normalisePeerId(peerId);
        List<Long> rows = jdbc.query(
                "SELECT last_acked_seq FROM replication_progress WHERE peer_id = ?",
                (rs, rowNum) -> rs.getLong("last_acked_seq"),
                id);
        return rows.isEmpty() ? 0L : rows.get(0);
    }

    /**
     * Advances {@code last_acked_seq} monotonically for {@code peerId} and clears retry state.
     * Creates the peer's row on the first ACK.
     *
     * @return the stored {@code last_acked_seq} after the update
     */
    public long advanceAck(String peerId, long ackedSeq) {
        String id = normalisePeerId(peerId);
        if (ackedSeq < 0) {
            throw new IllegalArgumentException("ackedSeq must be >= 0: " + ackedSeq);
        }
        Long stored = jdbc.queryForObject("""
                INSERT INTO replication_progress (peer_id, last_acked_seq, retry_count, next_retry_at, last_error, updated_at)
                VALUES (?, ?, 0, NULL, NULL, CURRENT_TIMESTAMP)
                ON CONFLICT (peer_id) DO UPDATE
                   SET last_acked_seq = GREATEST(replication_progress.last_acked_seq, EXCLUDED.last_acked_seq),
                       retry_count = 0,
                       next_retry_at = NULL,
                       last_error = NULL,
                       updated_at = CURRENT_TIMESTAMP
                RETURNING last_acked_seq""", Long.class, id, ackedSeq);
        return stored == null ? 0L : stored;
    }

    private static String normalisePeerId(String peerId) {
        if (peerId == null || peerId.isBlank()) {
            throw new IllegalArgumentException("peerId is required");
        }
        return peerId.trim().toUpperCase(Locale.ROOT);
    }
}
