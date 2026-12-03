package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplicationPolicyRegistryTest {

    @Test void returnsImmediatePolicyForS1AndS2() {
        ImmediateReplicationPolicy immediatePolicy = new ImmediateReplicationPolicy();
        ReplicationPolicyRegistry registry = new ReplicationPolicyRegistry(List.of(immediatePolicy));

        assertSame(immediatePolicy, registry.getPolicyForDestination("S1").orElseThrow());
        assertSame(immediatePolicy, registry.getPolicyForDestination("S2").orElseThrow());
    }

    @Test void normalizesDestinationIdsWhenRegisteringAndLookingUp() {
        ReplicationPolicy policy = policyFor(" s2 ");
        ReplicationPolicyRegistry registry = new ReplicationPolicyRegistry(List.of(policy));

        assertSame(policy, registry.getPolicyForDestination("S2").orElseThrow());
        assertSame(policy, registry.getPolicyForDestination("s2").orElseThrow());
        assertSame(policy, registry.getPolicyForDestination(" s2 ").orElseThrow());
    }

    @Test void returnsEmptyWhenS3OrS4PolicyIsNotRegistered() {
        ReplicationPolicyRegistry registry = new ReplicationPolicyRegistry(List.of(new ImmediateReplicationPolicy()));

        assertTrue(registry.getPolicyForDestination("S3").isEmpty());
        assertTrue(registry.getPolicyForDestination("S4").isEmpty());
    }

    @Test void rejectsDuplicatePoliciesForOneDestination() {
        ReplicationPolicy s2Policy = policyFor("S2");
        ReplicationPolicy anotherS2Policy = policyFor("S2");

        assertThrows(IllegalArgumentException.class,
                () -> new ReplicationPolicyRegistry(List.of(s2Policy, anotherS2Policy)));
    }

    @Test void rejectsNullPolicyList() {
        assertThrows(NullPointerException.class, () -> new ReplicationPolicyRegistry(null));
    }

    private static ReplicationPolicy policyFor(String destinationNodeId) {
        return new ReplicationPolicy() {
            @Override
            public Set<String> destinationNodeIds() {
                return Set.of(destinationNodeId);
            }

            @Override
            public List<CommittedEvent> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
                return List.of();
            }
        };
    }
}
