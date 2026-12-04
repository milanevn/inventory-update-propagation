package edu.inventory.node.replication;

/** Raised when a transport RPC to a peer fails (network unreachable, deadline exceeded, unavailable). */
public class ReplicationTransportException extends RuntimeException {

    private final String destinationNode;
    private final String statusCode;

    public ReplicationTransportException(String destinationNode, String statusCode, String message, Throwable cause) {
        super(message, cause);
        this.destinationNode = destinationNode;
        this.statusCode = statusCode;
    }

    public String destinationNode() {
        return destinationNode;
    }

    public String statusCode() {
        return statusCode;
    }
}
