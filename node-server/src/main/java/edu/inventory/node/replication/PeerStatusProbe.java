package edu.inventory.node.replication;

/**
 * Port for querying a peer's durable progress via {@code NodeService.GetStatus} (deadline 3 s),
 * used when becoming a replica's source after promote, detecting a rolled-back replica (T27),
 * and checking whether a conflict-quarantined replica has finished replaying.
 */
public interface PeerStatusProbe {

    /**
     * Queries {@code NodeService.GetStatus} on {@code destinationNode}.
     *
     * @throws ReplicationTransportException if the peer is unreachable, times out, or returns an invalid reply
     */
    PeerNodeStatus getStatus(String destinationNode);
}
