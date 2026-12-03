package edu.inventory.node.core;

/**
 * Why the primary rejected a client command after checking it against the data under the
 * {@code node_state} lock. The names equal the gRPC status codes returned to the client and stored in
 * {@code processed_requests.response_payload} (docs/thiet-ke.md, sections 3 and 5).
 */
public enum RejectionCode {
    /** CREATE_PRODUCT for a product that already exists. */
    ALREADY_EXISTS,
    /** STOCK_IN or STOCK_OUT for a product that does not exist. */
    NOT_FOUND,
    /** STOCK_OUT for more than the current stock, or STOCK_IN that would take the stock past {@code BIGINT}. */
    FAILED_PRECONDITION
}
