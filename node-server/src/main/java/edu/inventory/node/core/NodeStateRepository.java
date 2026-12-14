package edu.inventory.node.core;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * JDBC access to the single {@code node_state} row.
 *
 * <p>The write-path methods ({@link #lockForWrite()}, {@link #issueNextSeq()}, {@link #markApplied(long)})
 * join the caller's transaction ({@link Propagation#MANDATORY}) and fail without one: the caller
 * (inventory on the primary, replication on a replica, recovery during replay) commits the business rows,
 * {@code operation_log} and {@code node_state} together. {@link #initializeRoleIfMissing(String)} is the
 * exception: a one-off startup step outside the write path, so it runs in its own transaction.
 */
@Repository
public class NodeStateRepository {

    private static final String COLUMNS = "role, epoch, last_issued_seq, last_applied_seq, status";
    private static final RowMapper<NodeState> MAPPER = (rs, rowNum) -> new NodeState(
            rs.getString("role"),
            rs.getLong("epoch"),
            rs.getLong("last_issued_seq"),
            rs.getLong("last_applied_seq"),
            rs.getString("status"));

    private final JdbcTemplate jdbc;

    public NodeStateRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Reads the row without locking (status reporting). */
    public NodeState read() {
        return jdbc.queryForObject("SELECT " + COLUMNS + " FROM node_state WHERE singleton = TRUE", MAPPER);
    }

    /**
     * Locks the row ({@code SELECT ... FOR UPDATE}) until the caller's transaction ends. Every write path
     * takes this lock first, so writes on a node are serialised in {@code seq} order.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public NodeState lockForWrite() {
        return jdbc.queryForObject("SELECT " + COLUMNS + " FROM node_state WHERE singleton = TRUE FOR UPDATE", MAPPER);
    }

    /**
     * Primary only: issues {@code seq = last_issued_seq + 1} and advances {@code last_issued_seq} and
     * {@code last_applied_seq} together. The counter lives in the locked row, not in a database sequence,
     * so a rollback also undoes the increment and leaves no gap. Call {@link #lockForWrite()} first when
     * checks (such as request deduplication) must run under the same lock.
     *
     * @return the new {@code seq} and the epoch read in the same statement; stamp the event with this epoch
     * @throws IllegalStateException if the node is not {@code PRIMARY} or
     *         {@code last_issued_seq != last_applied_seq} (never true on a primary)
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public IssuedSeq issueNextSeq() {
        List<IssuedSeq> issued = jdbc.query("""
                UPDATE node_state
                   SET last_issued_seq = last_issued_seq + 1,
                       last_applied_seq = last_applied_seq + 1,
                       updated_at = CURRENT_TIMESTAMP
                 WHERE singleton = TRUE AND role = 'PRIMARY' AND last_issued_seq = last_applied_seq
                RETURNING epoch, last_issued_seq""",
                (rs, rowNum) -> new IssuedSeq(rs.getLong("epoch"), rs.getLong("last_issued_seq")));
        if (issued.isEmpty()) {
            throw new IllegalStateException("Cannot issue seq: node is not PRIMARY or counters differ " + read());
        }
        return issued.get(0);
    }

    /**
     * Replica and replay: records that the event with {@code seq} has been applied. Call it after
     * {@link OperationLogRepository#append} wrote that event in the same transaction. Only the next
     * contiguous {@code seq} is accepted; {@code last_issued_seq} is not touched.
     *
     * @throws IllegalStateException if the node is not {@code REPLICA}, {@code seq != last_applied_seq + 1},
     *         or {@code operation_log} has no row with this {@code seq}
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markApplied(long seq) {
        int updated = jdbc.update("""
                UPDATE node_state
                   SET last_applied_seq = ?, updated_at = CURRENT_TIMESTAMP
                 WHERE singleton = TRUE AND role = 'REPLICA' AND last_applied_seq = ? - 1
                   AND EXISTS (SELECT 1 FROM operation_log WHERE seq = ?)""", seq, seq, seq);
        if (updated != 1) {
            throw new IllegalStateException("Cannot mark seq " + seq
                    + " applied: node is not REPLICA, seq is not contiguous or not in operation_log " + read());
        }
    }

    /**
     * Promotes a {@code READY} replica to {@code PRIMARY} at {@code newEpoch} and aligns
     * {@code last_issued_seq = last_applied_seq} so the caller can issue {@code EPOCH_START} via
     * {@link #issueNextSeq()} in the same transaction.
     *
     * @throws IllegalStateException if the node is not {@code REPLICA}, not {@code READY}, or
     *         {@code newEpoch <= epoch}
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void promoteToPrimary(long newEpoch) {
        int updated = jdbc.update("""
                UPDATE node_state
                   SET role = 'PRIMARY',
                       epoch = ?,
                       last_issued_seq = last_applied_seq,
                       updated_at = CURRENT_TIMESTAMP
                 WHERE singleton = TRUE AND role = 'REPLICA' AND status = 'READY' AND epoch < ?""",
                newEpoch, newEpoch);
        if (updated != 1) {
            throw new IllegalStateException("Cannot promote node to epoch " + newEpoch + ": " + read());
        }
    }

    /**
     * Moves {@code node_state.epoch} forward to {@code epoch} when a peer from a newer epoch contacts
     * this node. Call under {@link #lockForWrite()}.
     *
     * @throws IllegalArgumentException if {@code epoch < 1}
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void advanceEpoch(long epoch) {
        if (epoch < 1) {
            throw new IllegalArgumentException("epoch must be >= 1: " + epoch);
        }
        jdbc.update("""
                UPDATE node_state
                   SET epoch = ?, updated_at = CURRENT_TIMESTAMP
                 WHERE singleton = TRUE AND epoch < ?""", epoch, epoch);
    }

    /**
     * Transitions the node to {@code QUARANTINED} (replication conflict or invariant failure).
     * Call under {@link #lockForWrite()}.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markQuarantined() {
        jdbc.update("UPDATE node_state SET status = 'QUARANTINED', updated_at = CURRENT_TIMESTAMP WHERE singleton = TRUE");
    }

    /**
     * Sets the role and node status decided by the startup check (docs/thiet-ke.md, section 6
     * "Khởi động an toàn"). Call under {@link #lockForWrite()}; epoch and {@code seq} counters are kept.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void assignRole(String role, String status) {
        jdbc.update("UPDATE node_state SET role = ?, status = ?, updated_at = CURRENT_TIMESTAMP WHERE singleton = TRUE",
                role, status);
    }

    /**
     * Transitions the node to {@code REPLICA} + {@code RESTORING} at {@code seq = 0} when starting
     * recovery replay, keeping {@code epoch} unchanged. Call under {@link #lockForWrite()}.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void resetForReplay() {
        jdbc.update("""
                UPDATE node_state
                   SET role = 'REPLICA',
                       last_issued_seq = 0,
                       last_applied_seq = 0,
                       status = 'RESTORING',
                       updated_at = CURRENT_TIMESTAMP
                 WHERE singleton = TRUE""");
    }

    /**
     * Completes recovery replay once the invariant check succeeds. Call under {@link #lockForWrite()}.
     *
     * @throws IllegalStateException if the node is no longer a {@code RESTORING} {@code REPLICA}
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markReadyFromRestoring() {
        int updated = jdbc.update("""
                UPDATE node_state
                   SET status = 'READY', updated_at = CURRENT_TIMESTAMP
                 WHERE singleton = TRUE AND role = 'REPLICA' AND status = 'RESTORING'""");
        if (updated != 1) {
            throw new IllegalStateException("Cannot mark node READY from RESTORING: " + read());
        }
    }

    /**
     * Stores {@code initialRole} only if the node has no role yet (fresh database). Called once at startup
     * by {@code NodeRoleInitializer}; opens its own transaction (see the class comment).
     *
     * @return the role stored in {@code node_state} after the call
     */
    @Transactional
    public String initializeRoleIfMissing(String initialRole) {
        jdbc.update("UPDATE node_state SET role = ?, updated_at = CURRENT_TIMESTAMP WHERE singleton = TRUE AND role IS NULL",
                initialRole);
        return jdbc.queryForObject("SELECT role FROM node_state WHERE singleton = TRUE", String.class);
    }
}
