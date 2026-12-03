package edu.inventory.node.replication;

/** Raised when a node whose durable role is not {@code REPLICA} receives an {@code ApplyEvents} batch. */
public class NodeNotReplicaException extends RuntimeException {
    public NodeNotReplicaException(String message) {
        super(message);
    }
}
