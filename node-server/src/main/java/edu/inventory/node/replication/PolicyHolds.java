package edu.inventory.node.replication;

import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ReplicationPolicy;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Tells why a policy selected nothing from a full page of events, using only the
 * {@link ReplicationPolicy} interface: a time-based hold (S3 events not yet due) is normal, while a
 * hold that remains however late it is (an S4 batch longer than the page) means the page is too
 * small and is worth a warning.
 */
final class PolicyHolds {

    /** Longer than any time-based hold: {@code delaySeconds} is at most 3600 (docs/thiet-ke.md, section 4). */
    static final Duration TIME_HOLD_HORIZON = Duration.ofDays(1);

    private PolicyHolds() {
    }

    /**
     * Returns {@code true} if {@code policy}, which selected nothing from {@code page} at {@code now},
     * would select something once time-based holds have passed.
     */
    static boolean heldOnlyByTime(ReplicationPolicy policy, long afterSeq, List<CommittedEvent> page, Instant now) {
        return !policy.selectBatch(afterSeq, page, now.plus(TIME_HOLD_HORIZON)).isEmpty();
    }
}
