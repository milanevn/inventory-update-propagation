package edu.inventory.node.inventory;

/**
 * A client request is malformed (gRPC {@code INVALID_ARGUMENT}). Thrown before the {@code node_state} lock,
 * so nothing is stored for it (docs/thiet-ke.md, section 5 "Lệnh ghi").
 */
public class InvalidRequestException extends edu.inventory.node.core.InvalidRequestException {
    public InvalidRequestException(String message) {
        super(message);
    }
}
