package edu.inventory.node.policy;

import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Resolves the registered replication policy for a destination node. */
@Component
public class ReplicationPolicyRegistry {

    private final Map<String, ReplicationPolicy> policiesByDestination;

    public ReplicationPolicyRegistry(List<ReplicationPolicy> policies) {
        Objects.requireNonNull(policies, "policies");
        Map<String, ReplicationPolicy> indexedPolicies = new HashMap<>();
        for (ReplicationPolicy policy : policies) {
            Objects.requireNonNull(policy, "policy");
            String destinationNodeId = Objects.requireNonNull(policy.destinationNodeId(), "destinationNodeId");
            if (destinationNodeId.isBlank()) {
                throw new IllegalArgumentException("destinationNodeId must not be blank");
            }
            ReplicationPolicy previous = indexedPolicies.putIfAbsent(destinationNodeId, policy);
            if (previous != null) {
                throw new IllegalArgumentException("Multiple replication policies for destination " + destinationNodeId);
            }
        }
        this.policiesByDestination = Map.copyOf(indexedPolicies);
    }

    public Optional<ReplicationPolicy> getPolicyForDestination(String destinationNodeId) {
        Objects.requireNonNull(destinationNodeId, "destinationNodeId");
        return Optional.ofNullable(policiesByDestination.get(destinationNodeId));
    }
}
