package edu.inventory.node.core;

import java.util.UUID;

/**
 * Outcome of a client command on the primary, as stored in {@code processed_requests.response_payload}
 * and returned again when the client retries with the same {@code request_id}.
 */
public sealed interface CommandResult {

    /** @param voucherNo {@code IN-<epoch>-<seq>} or {@code OUT-<epoch>-<seq>}; {@code null} for CREATE_PRODUCT */
    record Committed(UUID eventId, long epoch, long seq, String voucherNo) implements CommandResult {
        public Committed {
            if (eventId == null || epoch < 1 || seq < 1)
                throw new IllegalArgumentException("Invalid committed result: eventId=" + eventId + " epoch=" + epoch + " seq=" + seq);
        }
    }

    /** Rejected after checking the data; no seq was issued and no event exists. */
    record Rejected(RejectionCode code, String message) implements CommandResult {
        public Rejected {
            if (code == null) throw new IllegalArgumentException("code is required");
            if (message == null || message.isBlank()) throw new IllegalArgumentException("message is required");
        }
    }
}
