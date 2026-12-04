package edu.inventory.node.replication;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * JDBC access to {@code replication_progress}: one cursor row ({@code last_acked_seq}) and
 * persistent retry state per destination peer (docs/thiet-ke.md, section 3 and decisions 12, 17).
 */
@Repository
public class ReplicationProgressRepository {

    static final int MAX_ERROR_LENGTH = 500;

    private static final RowMapper<ReplicationProgress> ROW_MAPPER = (rs, rowNum) -> {
        OffsetDateTime nextRetry = rs.getObject("next_retry_at", OffsetDateTime.class);
        return new ReplicationProgress(
                rs.getString("peer_id"),
                rs.getLong("last_acked_seq"),
                rs.getInt("retry_count"),
                nextRetry == null ? null : nextRetry.toInstant(),
                rs.getString("last_error"));
    };

    private final JdbcTemplate jdbc;

    public ReplicationProgressRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns the durable progress row for {@code peerId}, or initial zeroed progress if absent. */
    public ReplicationProgress find(String peerId) {
        String id = normalisePeerId(peerId);
        List<ReplicationProgress> rows = jdbc.query("""
                SELECT peer_id, last_acked_seq, retry_count, next_retry_at, last_error
                  FROM replication_progress
                 WHERE peer_id = ?""", ROW_MAPPER, id);
        return rows.isEmpty() ? ReplicationProgress.initial(id) : rows.get(0);
    }

    /** Returns the acknowledged cursor of {@code peerId}, or {@code 0} if no row exists yet. */
    public long findLastAckedSeq(String peerId) {
        return find(peerId).lastAckedSeq();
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

    /**
     * Explicitly sets {@code last_acked_seq} (including rewinding it on {@code GAP_DETECTED},
     * rolled-back replica catch-up T27, or source handover after promote) and clears retry state.
     */
    public ReplicationProgress setCursor(String peerId, long cursorSeq) {
        String id = normalisePeerId(peerId);
        if (cursorSeq < 0) {
            throw new IllegalArgumentException("cursorSeq must be >= 0: " + cursorSeq);
        }
        ReplicationProgress stored = jdbc.queryForObject("""
                INSERT INTO replication_progress (peer_id, last_acked_seq, retry_count, next_retry_at, last_error, updated_at)
                VALUES (?, ?, 0, NULL, NULL, CURRENT_TIMESTAMP)
                ON CONFLICT (peer_id) DO UPDATE
                   SET last_acked_seq = EXCLUDED.last_acked_seq,
                       retry_count = 0,
                       next_retry_at = NULL,
                       last_error = NULL,
                       updated_at = CURRENT_TIMESTAMP
                RETURNING peer_id, last_acked_seq, retry_count, next_retry_at, last_error""",
                ROW_MAPPER, id, cursorSeq);
        return Objects.requireNonNull(stored);
    }

    /**
     * Records a failed send attempt without moving {@code last_acked_seq}, persisting the retry
     * count, backoff deadline and error summary.
     */
    public ReplicationProgress recordFailure(String peerId, int retryCount, Instant nextRetryAt, String lastError) {
        String id = normalisePeerId(peerId);
        if (retryCount < 1) {
            throw new IllegalArgumentException("retryCount must be >= 1: " + retryCount);
        }
        Objects.requireNonNull(nextRetryAt, "nextRetryAt");
        String truncatedError = truncateError(lastError);
        ReplicationProgress stored = jdbc.queryForObject("""
                INSERT INTO replication_progress (peer_id, last_acked_seq, retry_count, next_retry_at, last_error, updated_at)
                VALUES (?, 0, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (peer_id) DO UPDATE
                   SET retry_count = EXCLUDED.retry_count,
                       next_retry_at = EXCLUDED.next_retry_at,
                       last_error = EXCLUDED.last_error,
                       updated_at = CURRENT_TIMESTAMP
                RETURNING peer_id, last_acked_seq, retry_count, next_retry_at, last_error""",
                ROW_MAPPER, id, retryCount, OffsetDateTime.ofInstant(nextRetryAt, ZoneOffset.UTC), truncatedError);
        return Objects.requireNonNull(stored);
    }

    /** Records a {@code CONFLICT} error for {@code peerId} without moving {@code last_acked_seq}. */
    public ReplicationProgress recordConflict(String peerId, String lastError) {
        String id = normalisePeerId(peerId);
        String truncatedError = truncateError(lastError);
        ReplicationProgress stored = jdbc.queryForObject("""
                INSERT INTO replication_progress (peer_id, last_acked_seq, retry_count, next_retry_at, last_error, updated_at)
                VALUES (?, 0, 0, NULL, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (peer_id) DO UPDATE
                   SET retry_count = 0,
                       next_retry_at = NULL,
                       last_error = EXCLUDED.last_error,
                       updated_at = CURRENT_TIMESTAMP
                RETURNING peer_id, last_acked_seq, retry_count, next_retry_at, last_error""",
                ROW_MAPPER, id, truncatedError);
        return Objects.requireNonNull(stored);
    }

    private static String normalisePeerId(String peerId) {
        if (peerId == null || peerId.isBlank()) {
            throw new IllegalArgumentException("peerId is required");
        }
        return peerId.trim().toUpperCase(Locale.ROOT);
    }

    private static String truncateError(String error) {
        if (error == null) {
            return null;
        }
        return error.length() <= MAX_ERROR_LENGTH ? error : error.substring(0, MAX_ERROR_LENGTH);
    }
}
