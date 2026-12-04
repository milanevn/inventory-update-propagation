package edu.inventory.node.replication;

/**
 * Raised by {@link ReplicationFetchService} when {@code FetchRequest.epoch} is newer than this
 * node's epoch (this node is a stale primary and must not serve old history).
 */
public class StaleEpochFetchException extends RuntimeException {
    public StaleEpochFetchException(String message) {
        super(message);
    }
}
