package edu.inventory.node.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/** Peer gRPC endpoints ({@code host:port}) bound from {@code cluster.peers.s1..s4}. */
@ConfigurationProperties(prefix = "cluster")
public record ClusterProperties(Map<String, String> peers) {

    public static final List<String> CLUSTER_NODE_IDS = List.of("S1", "S2", "S3", "S4");

    public ClusterProperties {
        Map<String, String> normalized = new LinkedHashMap<>();
        if (peers != null) {
            peers.forEach((key, value) -> {
                if (key != null && !key.isBlank() && value != null && !value.isBlank()) {
                    normalized.put(key.trim().toUpperCase(Locale.ROOT), value.trim());
                }
            });
        }
        peers = Map.copyOf(normalized);
    }

    public Optional<String> endpointFor(String nodeId) {
        if (nodeId == null) return Optional.empty();
        return Optional.ofNullable(peers.get(nodeId.trim().toUpperCase(Locale.ROOT)));
    }
}
