package edu.inventory.node.support;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NodeClusterTest {

    @Test void stopsReplicasInReverseStartOrderAndThePrimaryLast() {
        assertEquals(List.of("S3", "S2", "S1"), NodeCluster.stopOrder(List.of("S1", "S2", "S3")));
        // restart("S1") puts S1 at the end of the running nodes; start("S2", "S1") keeps the caller's order.
        assertEquals(List.of("S3", "S2", "S1"), NodeCluster.stopOrder(List.of("S2", "S3", "S1")));
        assertEquals(List.of("S2", "S1"), NodeCluster.stopOrder(List.of("S2", "S1")));
        // S1 already stopped.
        assertEquals(List.of("S3", "S2"), NodeCluster.stopOrder(List.of("S2", "S3")));
        assertEquals(List.of(), NodeCluster.stopOrder(List.of()));
    }
}
