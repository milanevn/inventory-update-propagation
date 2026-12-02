package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Default selector active until TV3's {@code policy} beans are wired in: sends immediately to
 * {@code S2} (up to 100 contiguous events per RPC, docs/thiet-ke.md section 4) and holds other
 * routes so S3 (delay) and S4 (batch) are never shipped prematurely.
 */
public class ImmediateS2BatchSelector implements DestinationBatchSelector {

    public static final int MAX_EVENTS_PER_BATCH = 100;

    @Override
    public List<EventEnvelope> selectBatch(String destinationNode, long afterSeq,
                                           List<LoggedEvent> candidates, Instant now) {
        if (destinationNode == null || !"S2".equals(destinationNode.trim().toUpperCase(Locale.ROOT))) {
            return List.of();
        }
        if (candidates == null || candidates.isEmpty()) {
            return List.of();
        }
        int capacity = Math.min(candidates.size(), MAX_EVENTS_PER_BATCH);
        List<EventEnvelope> selected = new ArrayList<>(capacity);
        long expectedSeq = afterSeq + 1;
        for (LoggedEvent candidate : candidates) {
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
