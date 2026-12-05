package edu.inventory.node.core;

/**
 * The node is {@code QUARANTINED} or {@code RESTORING} and serves neither reads, writes nor replication
 * (gRPC {@code UNAVAILABLE}; docs/thiet-ke.md, section 6 "Trạng thái node"), or its startup check has not
 * finished and it takes no writes or events yet ({@link StartupGate}). {@code GetStatus} always answers.
 * Shared by every package that serves client or peer requests.
 */
public class NodeUnavailableException extends RuntimeException {

    public NodeUnavailableException(String message) {
        super(message);
    }

    /** @throws NodeUnavailableException unless {@code status} (from {@code node_state}) is {@code READY} */
    public static void requireReady(String status) {
        if (!"READY".equals(status)) throw new NodeUnavailableException("node is " + status);
    }
}
