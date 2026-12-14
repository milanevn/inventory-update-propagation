package edu.inventory.domain;

import java.util.List;

/**
 * Fetches committed events from a source node during recovery replay
 * (docs/thiet-ke.md, section 6 "Phục hồi dữ liệu" & "Primary cũ quay lại").
 */
public interface EventFetchTransport {

    /**
     * Calls {@code ReplicationService.FetchEvents} on {@code sourceNode}.
     *
     * @param sourceNode node id of the primary to fetch from
     * @param requesterNodeId this replica's node id (used by source to apply its receiving policy)
     * @param epoch request epoch (at most the source's epoch)
     * @param afterSeq fetch events with {@code seq > afterSeq}
     * @param limit maximum number of raw log rows read on the source (1..500)
     */
    FetchBatch fetchEvents(String sourceNode, String requesterNodeId, long epoch, long afterSeq, int limit);

    record FetchBatch(List<EventEnvelope> events, long highWatermarkSeq) {
        public FetchBatch {
            events = List.copyOf(events);
            if (highWatermarkSeq < 0) {
                throw new IllegalArgumentException("highWatermarkSeq must be >= 0: " + highWatermarkSeq);
            }
        }
    }
}
