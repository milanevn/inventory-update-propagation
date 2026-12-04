package edu.inventory.node.replication;

import java.time.Instant;
import java.util.Locale;

/**
 * One destination's row in {@code replication_progress}: acknowledged cursor and persistent retry
 * state (docs/thiet-ke.md, section 3 and decision 17).
 */
public record ReplicationProgress(String peerId, long lastAckedSeq, int retryCount,
                                  Instant nextRetryAt, String lastError) {

    public ReplicationProgress {
        if (peerId == null || peerId.isBlank()) {
            throw new IllegalArgumentException("peerId is required");
        }
        peerId = peerId.trim().toUpperCase(Locale.ROOT);
        if (lastAckedSeq < 0) {
            throw new IllegalArgumentException("lastAckedSeq must be >= 0: " + lastAckedSeq);
        }
        if (retryCount < 0) {
            throw new IllegalArgumentException("retryCount must be >= 0: " + retryCount);
        }
    }

    public static ReplicationProgress initial(String peerId) {
        return new ReplicationProgress(peerId, 0L, 0, null, null);
    }

    /** Returns {@code true} if no retry backoff is active or {@code now} has reached {@code nextRetryAt}. */
    public boolean isRetryDue(Instant now) {
        return nextRetryAt == null || !now.isBefore(nextRetryAt);
    }
}
