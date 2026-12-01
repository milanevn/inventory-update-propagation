package edu.inventory.node.inventory;

import java.util.UUID;
import java.util.regex.Pattern;

/** Format checks of client request fields, shared by commands and queries (docs/thiet-ke.md section 5). */
final class RequestText {
    /** The canonical 8-4-4-4-12 hex form only; {@link UUID#fromString} also accepts short forms like "1-1-1-1-1". */
    private static final Pattern CANONICAL_UUID =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    private RequestText() {
    }

    /**
     * A UUID in canonical form, so two different strings never deduplicate to the same request. The value is not
     * echoed in the error: it has no length limit and the message travels in a gRPC header.
     *
     * @throws InvalidRequestException otherwise
     */
    static UUID uuid(String value, String field) {
        if (value == null || !CANONICAL_UUID.matcher(value).matches())
            throw new InvalidRequestException(field + " must be a UUID (8-4-4-4-12 hex)");
        return UUID.fromString(value);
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
