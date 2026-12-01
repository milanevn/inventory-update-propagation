package edu.inventory.node.core;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * Request deduplication in {@code processed_requests} (docs/thiet-ke.md, section 4 "Ghi tại primary", step 3).
 * Committed requests are stored by {@link EventApplier} with their event; this class answers retries and
 * stores requests rejected after checking the data. Shared by every write path on the primary (client
 * commands, {@code UpdatePolicy}). Both methods join the caller's transaction, which holds the
 * {@code node_state} lock.
 */
@Repository
public class ProcessedRequestRepository {

    /**
     * @param sameRequest the stored {@code request_payload} equals the new one, compared as {@code jsonb}
     */
    public record StoredRequest(boolean sameRequest, String responsePayload) {
    }

    private final JdbcTemplate jdbc;

    public ProcessedRequestRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** The stored result of an earlier request with this id, if any. */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<StoredRequest> find(UUID requestId, String requestPayload) {
        return jdbc.query("""
                        SELECT request_payload = CAST(? AS jsonb) AS same_request, response_payload::text AS response
                          FROM processed_requests WHERE request_id = ?""",
                (rs, rowNum) -> new StoredRequest(rs.getBoolean("same_request"), rs.getString("response")),
                requestPayload, requestId).stream().findFirst();
    }

    /** Stores the result of a request rejected after checking the data; no event, so {@code event_id} is NULL. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void insertRejected(UUID requestId, String requestPayload, String responsePayload) {
        jdbc.update("""
                INSERT INTO processed_requests (request_id, event_id, request_payload, response_payload)
                VALUES (?, NULL, CAST(? AS jsonb), CAST(? AS jsonb))""", requestId, requestPayload, responsePayload);
    }
}
