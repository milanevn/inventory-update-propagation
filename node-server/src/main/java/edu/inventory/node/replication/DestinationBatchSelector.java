package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;

import java.time.Instant;
import java.util.List;

/**
 * Selects the contiguous prefix of pending committed events eligible to be sent to a destination
 * peer in one {@code ApplyEvents} call.
 *
 * <p>Signature mirrors {@code policy.ReplicationPolicy.selectBatch(afterSeq, candidates, now)} so
 * TV3's route policies (S2 immediate, S3 delay, S4 batch) plug into the replication worker without
 * changing the worker loop.
 */
@FunctionalInterface
public interface DestinationBatchSelector {

    /**
     * @param destinationNode target peer ID (e.g. {@code S2}, {@code S3}, {@code S4})
     * @param afterSeq destination's current acknowledged cursor ({@code >= 0})
     * @param candidates committed events with {@code seq > afterSeq} in ascending {@code seq} order
     * @param now current node time from {@code Clock}
     * @return contiguous prefix starting at {@code afterSeq + 1} to send now, or empty if none eligible
     */
    List<EventEnvelope> selectBatch(String destinationNode, long afterSeq,
                                    List<LoggedEvent> candidates, Instant now);
}
