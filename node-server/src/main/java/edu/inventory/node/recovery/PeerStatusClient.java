package edu.inventory.node.recovery;

import java.util.Optional;

/** Queries a peer node's {@code GetStatus} RPC without tying {@code recovery} to gRPC stubs. */
public interface PeerStatusClient {

    /**
     * Queries {@code nodeId} for its current status.
     *
     * @return the peer status, or {@link Optional#empty()} if the peer is unreachable or timed out
     */
    Optional<PeerStatus> fetchStatus(String nodeId);

    record PeerStatus(String nodeId, String role, long epoch, long lastIssuedSeq, long lastAppliedSeq, String status) {
    }
}
