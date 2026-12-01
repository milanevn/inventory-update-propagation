package edu.inventory.cli;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Addresses of S1..S4, read from the same {@code PEER_S1..PEER_S4} variables as the nodes
 * (docs/van-hanh.md, section 3), defaulting to the local cluster on ports 9101..9104.
 */
final class NodeAddresses {
    static final String[] NODE_IDS = {"S1", "S2", "S3", "S4"};

    private NodeAddresses() { }

    /** Node id to {@code host:port}, in S1..S4 order. */
    static Map<String, String> fromEnvironment(Map<String, String> env) {
        Map<String, String> nodes = new LinkedHashMap<>();
        for (int i = 0; i < NODE_IDS.length; i++) {
            String value = env.get("PEER_" + NODE_IDS[i]);
            nodes.put(NODE_IDS[i], value == null || value.isBlank() ? "localhost:" + (9101 + i) : value.trim());
        }
        return nodes;
    }

    /** {@code S1..S4} (any case) maps to its address; anything else is taken as {@code host:port}. */
    static String resolve(Map<String, String> nodes, String nodeOrTarget) {
        String address = nodes.get(nodeOrTarget.toUpperCase(Locale.ROOT));
        return address != null ? address : nodeOrTarget;
    }
}
