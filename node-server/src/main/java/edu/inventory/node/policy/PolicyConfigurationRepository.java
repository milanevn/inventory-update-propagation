package edu.inventory.node.policy;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Reads the durable configuration version from the policy rows maintained by {@code EventApplier}. */
@Repository
public class PolicyConfigurationRepository {
    private final JdbcTemplate jdbc;

    public PolicyConfigurationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** The two policy values this node currently has; read-only, for GetStatus. */
    public record Values(int delaySeconds, int batchSize) {}

    public Values currentValues() {
        return jdbc.queryForObject("SELECT delay_seconds, batch_size FROM replication_policy WHERE singleton = TRUE",
                (rs, row) -> new Values(rs.getInt(1), rs.getInt(2)));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public long currentVersion() {
        Long version = jdbc.queryForObject(
                "SELECT config_version FROM replication_policy WHERE singleton = TRUE", Long.class);
        if (version == null) throw new IllegalStateException("replication policy configuration is missing");
        return version;
    }
}
