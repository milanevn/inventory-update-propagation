package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Immediate propagation policy for routes that use immediate delivery (docs/thiet-ke.md, section 4).
 *
 * <p>Selects the contiguous events immediately after the destination cursor in ascending
 * {@code seq} order. Stops before any non-contiguous sequence so events are never skipped or
 * reordered. The worker applies the per-call transport limit.
 */
@Component
public class ImmediateReplicationPolicy implements ReplicationPolicy {

    @Override
    public Set<String> destinationNodeIds() {
        return Set.of("S1", "S2");
    }

    @Override
    public List<EventEnvelope> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
        if (afterSeq < 0) {
            throw new IllegalArgumentException("afterSeq must be >= 0: " + afterSeq);
        }
        Objects.requireNonNull(candidates, "candidates");
        Objects.requireNonNull(now, "now");
        if (candidates.isEmpty()) {
            return List.of();
        }

        List<EventEnvelope> selected = new ArrayList<>(candidates.size());
        long expectedSeq = afterSeq + 1;
        for (CommittedEvent candidate : candidates) {
            if (candidate == null) {
                throw new IllegalArgumentException("candidate must not be null");
            }
            EventEnvelope event = candidate.envelope();
            if (event.seq() != expectedSeq) {
                break;
            }
            selected.add(event);
            expectedSeq++;
        }
        return List.copyOf(selected);
    }
}
