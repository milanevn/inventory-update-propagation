package edu.inventory.node.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Shared token of the internal RPCs ({@code cluster.auth.token}, {@code CLUSTER_TOKEN}; docs/thiet-ke.md,
 * section 5 "Xác thực" and decision 7). The node checks it on the RPCs that need a token and sends it on
 * every call to a peer. A blank token, or one with a character outside printable ASCII (a gRPC header value
 * cannot carry it), stops the node at startup instead of leaving the RPCs open.
 */
@ConfigurationProperties(prefix = "cluster.auth")
public record ClusterAuthProperties(String token) {

    /** Default of {@code CLUSTER_TOKEN} in {@code application.yml} and the scripts: for the local cluster only. */
    public static final String LOCAL_DEFAULT_TOKEN = "local_only_change_me";

    public ClusterAuthProperties {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("CLUSTER_TOKEN (cluster.auth.token) must not be blank");
        }
        if (!token.chars().allMatch(c -> c >= 0x20 && c <= 0x7E)) {
            throw new IllegalArgumentException(
                    "CLUSTER_TOKEN (cluster.auth.token) must contain printable ASCII characters only");
        }
    }

    /** True when the node runs with the default token from the repository, so the check protects nothing. */
    public boolean isLocalDefault() {
        return LOCAL_DEFAULT_TOKEN.equals(token);
    }
}
