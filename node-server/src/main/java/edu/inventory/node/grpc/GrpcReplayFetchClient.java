package edu.inventory.node.grpc;

import edu.inventory.domain.EventFetchTransport;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.recovery.ReplayFetchClient;
import org.springframework.stereotype.Component;

/** Adapter from {@link EventFetchTransport} to {@link ReplayFetchClient} for {@code ReplayService}. */
@Component
public class GrpcReplayFetchClient implements ReplayFetchClient {

    private final EventFetchTransport fetchTransport;

    public GrpcReplayFetchClient(EventFetchTransport fetchTransport) {
        this.fetchTransport = fetchTransport;
    }

    @Override
    public FetchBatch fetchEvents(String sourceNode, String requesterNodeId, long epoch, long afterSeq, int limit) {
        return fetchTransport.fetchEvents(sourceNode, requesterNodeId, epoch, afterSeq, limit);
    }
}
