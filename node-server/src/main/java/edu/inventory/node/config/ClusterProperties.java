package edu.inventory.node.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Peer gRPC endpoints configured via {@code cluster.peers.s1..s4} ({@code PEER_S1..PEER_S4}).
 * Keys are normalised to uppercase node IDs ({@code S1..S4}).
 */
@ConfigurationProperties(prefix = "cluster")
public record ClusterProperties(Map<String, String> peers) {

    public static final List<String> CLUSTER_NODE_IDS = List.of("S1", "S2", "S3", "S4");

    public ClusterProperties {
        Map<String, String> normalised = new LinkedHashMap<>();
        if (peers != null) {
            for (Map.Entry<String, String> entry : peers.entrySet()) {
                if (entry.getValue() == null || entry.getValue().isBlank()) {
                    continue;
                }
                String id = normaliseNodeId(entry.getKey());
                PeerAddress parsed = PeerAddress.parse(entry.getValue());
                normalised.put(id, parsed.host() + ":" + parsed.port());
            }
        }
        peers = Map.copyOf(normalised);
    }

    /** Returns the raw configured endpoint of {@code nodeId}, if present. */
    public Optional<String> endpointFor(String nodeId) {
        if (nodeId == null || nodeId.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(peers.get(normaliseNodeId(nodeId)));
    }

    /** Returns the parsed {@code host:port} endpoint of {@code nodeId}. */
    public PeerAddress peerAddress(String nodeId) {
        String key = normaliseNodeId(nodeId);
        String value = peers.get(key);
        if (value == null) {
            throw new IllegalArgumentException("Unknown peer node: " + nodeId);
        }
        return PeerAddress.parse(value);
    }

    private static String normaliseNodeId(String nodeId) {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("Peer node id is required");
        }
        return nodeId.trim().toUpperCase(Locale.ROOT);
    }

    public record PeerAddress(String host, int port) {
        public PeerAddress {
            if (host == null || host.isBlank()) {
                throw new IllegalArgumentException("Peer host is required");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Invalid peer port: " + port);
            }
        }

        public static PeerAddress parse(String address) {
            if (address == null || address.isBlank()) {
                throw new IllegalArgumentException("Peer address is required");
            }
            String trimmed = address.trim();
            int colon = trimmed.lastIndexOf(':');
            if (colon <= 0 || colon == trimmed.length() - 1) {
                throw new IllegalArgumentException("Invalid peer address (expected host:port): " + address);
            }
            String host = trimmed.substring(0, colon).trim();
            int port;
            try {
                port = Integer.parseInt(trimmed.substring(colon + 1).trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid peer port in address: " + address, e);
            }
            return new PeerAddress(host, port);
        }
    }
}
