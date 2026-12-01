package edu.inventory.node.inventory;

/**
 * A client command is malformed (gRPC {@code INVALID_ARGUMENT}). Thrown before the {@code node_state} lock,
 * so nothing is stored for it (docs/thiet-ke.md, section 5 "Lệnh ghi").
 */
public class InvalidCommandException extends RuntimeException {
    public InvalidCommandException(String message) {
        super(message);
    }
}
