package edu.inventory.node.inventory;

/** Format check of a text field of a client request, shared by commands and queries (docs/thiet-ke.md section 5). */
final class RequestText {
    private RequestText() {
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
