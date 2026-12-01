package edu.inventory.node.inventory;

import edu.inventory.domain.EventType;

import java.util.UUID;

/**
 * A well-formed client write command. Build it with {@link #parse}, which applies the format checks of
 * docs/thiet-ke.md section 5 "Lệnh ghi"; checks against the data (product exists, enough stock) happen
 * later under the {@code node_state} lock.
 */
public sealed interface Command {

    int MAX_PRODUCT_CODE = 64;
    int MAX_PRODUCT_NAME = 200;
    int MAX_UNIT = 32;

    UUID requestId();

    EventType operation();

    String productCode();

    record CreateProduct(UUID requestId, String productCode, String productName, String unit) implements Command {
        @Override public EventType operation() {
            return EventType.CREATE_PRODUCT;
        }
    }

    record StockIn(UUID requestId, String productCode, long quantity) implements Command {
        @Override public EventType operation() {
            return EventType.STOCK_IN;
        }
    }

    record StockOut(UUID requestId, String productCode, long quantity) implements Command {
        @Override public EventType operation() {
            return EventType.STOCK_OUT;
        }
    }

    /**
     * Checks the request fields as received (empty strings and 0 are protobuf's "not set").
     *
     * @param operation {@code null} when the request carries no known operation
     * @throws InvalidCommandException if the request is malformed
     */
    static Command parse(String requestId, EventType operation, String productCode, String productName, String unit,
                         long quantity) {
        UUID id = requestId(requestId);
        if (operation == null || !operation.isBusiness())
            throw new InvalidCommandException("operation must be CREATE_PRODUCT, STOCK_IN or STOCK_OUT: " + operation);
        String code = text(productCode, "product_code", MAX_PRODUCT_CODE);
        String name = productName == null ? "" : productName;
        String unitText = unit == null ? "" : unit;
        if (operation == EventType.CREATE_PRODUCT) {
            if (quantity != 0) throw new InvalidCommandException("quantity is not used by CREATE_PRODUCT");
            return new CreateProduct(id, code, text(name, "product_name", MAX_PRODUCT_NAME),
                    text(unitText, "unit", MAX_UNIT));
        }
        if (!name.isEmpty() || !unitText.isEmpty())
            throw new InvalidCommandException("product_name and unit are only used by CREATE_PRODUCT");
        if (quantity <= 0) throw new InvalidCommandException("quantity must be > 0: " + quantity);
        return operation == EventType.STOCK_IN ? new StockIn(id, code, quantity) : new StockOut(id, code, quantity);
    }

    private static UUID requestId(String value) {
        try {
            return UUID.fromString(value == null ? "" : value);
        } catch (IllegalArgumentException e) {
            throw new InvalidCommandException("request_id must be a UUID: " + value);
        }
    }

    /** Required text, at most {@code max} code points (PostgreSQL VARCHAR counts characters, not UTF-16 units). */
    private static String text(String value, String field, int max) {
        if (value == null || value.isBlank()) throw new InvalidCommandException(field + " is required");
        if (value.codePointCount(0, value.length()) > max)
            throw new InvalidCommandException(field + " must be at most " + max + " characters");
        return value;
    }
}
