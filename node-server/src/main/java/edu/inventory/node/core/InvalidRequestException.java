package edu.inventory.node.core;

/** A malformed client request that should be returned as gRPC {@code INVALID_ARGUMENT}. */
public class InvalidRequestException extends RuntimeException {
    public InvalidRequestException(String message) {
        super(message);
    }

    public InvalidRequestException(String message, Throwable cause) {
        super(message, cause);
    }
}
