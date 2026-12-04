package edu.inventory.node.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Startup check ({@code node.startup-check.enabled}, {@code STARTUP_CHECK_ENABLED}; docs/thiet-ke.md,
 * section 6 "Khởi động an toàn"). Enabled by default; integration tests that run one node without peers
 * turn it off.
 */
@ConfigurationProperties(prefix = "node.startup-check")
public record StartupCheckProperties(@DefaultValue("true") boolean enabled) {
}
