package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;

import java.time.Instant;
import java.util.List;
import java.util.Set;

/**
 * Propagation policy for a single replication route.
 *
 * <p>Evaluates pending events committed after the destination's cursor and selects the contiguous
 * prefix eligible for sending at {@code now}. Implementations must never skip an event or
 * introduce a gap in sequence numbers.
 */
public interface ReplicationPolicy {

    /** Returns the destination node IDs served by this policy. */
    Set<String> destinationNodeIds();

    /**
     * Selects the contiguous prefix of {@code candidates} starting at {@code afterSeq + 1} that is
     * eligible to be sent at {@code now}.
     *
     * @param afterSeq the destination's current acknowledged cursor ({@code >= 0})
     * @param candidates committed events with {@code seq > afterSeq}, ordered by ascending {@code seq}
     * @param now current node time from {@code Clock}
     * @return contiguous events in ascending {@code seq} order starting from {@code afterSeq + 1},
     *         or an empty list if none are eligible
     */
    List<EventEnvelope> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now);
}
