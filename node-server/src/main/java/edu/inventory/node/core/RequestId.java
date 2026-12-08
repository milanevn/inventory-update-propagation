package edu.inventory.node.core;

import java.util.UUID;
import java.util.regex.Pattern;

/** Canonical request ID parsing shared by RPC adapters and command validation. */
public final class RequestId {
    private static final Pattern CANONICAL_UUID = Pattern.compile(
            "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    private RequestId() {
    }

    public static UUID parse(String value, String field) {
        if (value == null || !CANONICAL_UUID.matcher(value).matches()) {
            throw new InvalidRequestException(field + " must be a UUID (8-4-4-4-12 hex)");
        }
        return UUID.fromString(value);
    }
}
