package edu.inventory.node.recovery;

import edu.inventory.domain.EventFetchTransport.FetchBatch;

/** Queries a primary node's {@code FetchEvents} RPC without tying {@code recovery} to gRPC stubs. */
public interface ReplayFetchClient {

    FetchBatch fetchEvents(String sourceNode, String requesterNodeId, long epoch, long afterSeq, int limit);
}
