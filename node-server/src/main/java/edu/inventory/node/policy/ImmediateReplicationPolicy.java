package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Immediate propagation policy for the {@code S1 -> S2} route (docs/thiet-ke.md, section 4).
 *
 * <p>Selects up to {@value #MAX_EVENTS_PER_BATCH} contiguous events immediately after the
 * destination cursor in ascending {@code seq} order. Stops before any non-contiguous sequence so
 * events are never skipped or reordered.
 */
@Component
public class ImmediateReplicationPolicy implements ReplicationPolicy {

    public static final int MAX_EVENTS_PER_BATCH = 100;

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

        int capacity = Math.min(candidates.size(), MAX_EVENTS_PER_BATCH);
        List<EventEnvelope> selected = new ArrayList<>(capacity);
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
            if (selected.size() == MAX_EVENTS_PER_BATCH) {
                break;
            }
            expectedSeq++;
        }
        return List.copyOf(selected);
    }
}
