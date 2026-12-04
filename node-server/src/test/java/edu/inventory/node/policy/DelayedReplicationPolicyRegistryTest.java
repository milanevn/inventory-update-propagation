package edu.inventory.node.policy;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class DelayedReplicationPolicyRegistryTest {

    @Test
    void registersImmediateForS1AndS2AndDelayedForS3WithoutDuplicateDestinations() {
        ImmediateReplicationPolicy immediate = new ImmediateReplicationPolicy();
        DelayedReplicationPolicy delayed = new DelayedReplicationPolicy(
                before -> List.of(), Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));

        assertEquals(Set.of("S1", "S2"), immediate.destinationNodeIds());
        assertEquals(Set.of("S3"), delayed.destinationNodeIds());
        assertEquals(Set.of(), intersection(immediate.destinationNodeIds(), delayed.destinationNodeIds()));

        ReplicationPolicyRegistry registry = new ReplicationPolicyRegistry(List.of(immediate, delayed));

        assertSame(immediate, registry.getPolicyForDestination("S1").orElseThrow());
        assertSame(immediate, registry.getPolicyForDestination("S2").orElseThrow());
        assertSame(delayed, registry.getPolicyForDestination("S3").orElseThrow());
    }

    private static Set<String> intersection(Set<String> left, Set<String> right) {
        return left.stream().filter(right::contains).collect(java.util.stream.Collectors.toSet());
    }
}
