package edu.inventory.node.inventory;

import edu.inventory.node.core.RequestId;

import java.util.UUID;

/** Format checks of client request fields, shared by commands and queries (docs/thiet-ke.md section 5). */
final class RequestText {
    private RequestText() {
    }

    /**
     * A UUID in canonical form, so two different strings never deduplicate to the same request. The value is not
     * echoed in the error: it has no length limit and the message travels in a gRPC header.
     *
     * @throws InvalidRequestException otherwise
     */
    static UUID uuid(String value, String field) {
        try {
            return RequestId.parse(value, field);
        } catch (edu.inventory.node.core.InvalidRequestException error) {
            throw new InvalidRequestException(error.getMessage());
        }
    }

    /**
     * Required, at most {@code max} code points (PostgreSQL VARCHAR counts characters, not UTF-16 units), and
     * without U+0000, which PostgreSQL cannot store in text or jsonb.
     *
     * @throws InvalidRequestException otherwise
     */
    static String required(String value, String field, int max) {
        if (value == null || value.isBlank()) throw new InvalidRequestException(field + " is required");
        if (value.indexOf('\u0000') >= 0) throw new InvalidRequestException(field + " must not contain U+0000");
        if (value.codePointCount(0, value.length()) > max)
            throw new InvalidRequestException(field + " must be at most " + max + " characters");
        return value;
    }
}
