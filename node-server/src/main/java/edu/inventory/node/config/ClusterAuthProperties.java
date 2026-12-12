package edu.inventory.node.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Shared token of the internal RPCs ({@code cluster.auth.token}, {@code CLUSTER_TOKEN}; docs/thiet-ke.md,
 * section 5 "Xác thực" and decision 7). The node checks it on the RPCs that need a token and sends it on
 * every call to a peer. A blank token stops the node at startup instead of leaving the RPCs open.
 */
@ConfigurationProperties(prefix = "cluster.auth")
public record ClusterAuthProperties(String token) {

    public ClusterAuthProperties {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("CLUSTER_TOKEN (cluster.auth.token) must not be blank");
        }
    }
}
