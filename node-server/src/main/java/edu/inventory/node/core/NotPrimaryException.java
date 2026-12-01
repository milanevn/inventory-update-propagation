package edu.inventory.node.core;

/**
 * A write reached a node that is not the primary (gRPC {@code FAILED_PRECONDITION}; docs/thiet-ke.md,
 * sections 4 and 5). Checked on the locked {@code node_state} row; nothing is stored for the request.
 */
public class NotPrimaryException extends RuntimeException {
    public NotPrimaryException(String message) {
        super(message);
    }
}
