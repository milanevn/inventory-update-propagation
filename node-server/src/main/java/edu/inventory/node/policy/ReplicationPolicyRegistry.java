package edu.inventory.node.policy;

import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Resolves the registered replication policy for a destination node. */
@Component
public class ReplicationPolicyRegistry {

    private final Map<String, ReplicationPolicy> policiesByDestination;

    public ReplicationPolicyRegistry(List<ReplicationPolicy> policies) {
        Objects.requireNonNull(policies, "policies");
        Map<String, ReplicationPolicy> indexedPolicies = new HashMap<>();
        for (ReplicationPolicy policy : policies) {
            Objects.requireNonNull(policy, "policy");
            Set<String> destinationNodeIds = Objects.requireNonNull(policy.destinationNodeIds(), "destinationNodeIds");
            if (destinationNodeIds.isEmpty()) {
                throw new IllegalArgumentException("destinationNodeIds must not be empty");
            }

            Set<String> normalizedDestinations = new HashSet<>();
            for (String destinationNodeId : destinationNodeIds) {
                String normalizedDestination = normalizeDestinationNodeId(destinationNodeId);
                if (!normalizedDestinations.add(normalizedDestination)) {
                    throw new IllegalArgumentException("Duplicate destination in policy: " + normalizedDestination);
                }
                ReplicationPolicy previous = indexedPolicies.putIfAbsent(normalizedDestination, policy);
                if (previous != null) {
                    throw new IllegalArgumentException(
                            "Multiple replication policies for destination " + normalizedDestination);
                }
            }
        }
        this.policiesByDestination = Map.copyOf(indexedPolicies);
    }

    public Optional<ReplicationPolicy> getPolicyForDestination(String destinationNodeId) {
        return Optional.ofNullable(policiesByDestination.get(normalizeDestinationNodeId(destinationNodeId)));
    }

    private static String normalizeDestinationNodeId(String destinationNodeId) {
        String normalized = Objects.requireNonNull(destinationNodeId, "destinationNodeId").trim()
                .toUpperCase(Locale.ROOT);
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException("destinationNodeId must not be blank");
        }
        return normalized;
    }
}
