package edu.inventory.node.support;

import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.grpc.GrpcServerLifecycle;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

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

    /** Ports for test nodes stay out of the ephemeral range, so outgoing connections cannot take them. */
    @Test void handsOutDistinctPortsOutsideTheEphemeralRange() {
        Set<Integer> ports = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            int port = AbstractNodeIT.freePort();
            assertTrue(port >= AbstractNodeIT.PORT_RANGE_START && port <= AbstractNodeIT.PORT_RANGE_END,
                    "port " + port + " outside the test range");
            assertTrue(ports.add(port), "port " + port + " handed out twice");
        }
    }

    /** The retry of {@link NodeCluster#start} must recognise the bind failure of the real lifecycle. */
    @Test void recognisesTheBindFailureOfGrpcServerLifecycleOnly() throws Exception {
        try (ServerSocket taken = new ServerSocket(AbstractNodeIT.freePort())) {
            GrpcServerLifecycle lifecycle = new GrpcServerLifecycle(List.of(), List.of(),
                    new NodeProperties("S4", "REPLICA", taken.getLocalPort()), mock(NodeStateRepository.class));
            RuntimeException bindFailure = assertThrows(RuntimeException.class, lifecycle::start);
            // Spring wraps the lifecycle's exception when the context fails to start.
            assertTrue(NodeCluster.isPortInUse(new IllegalStateException("context failed", bindFailure)));
        }
        assertFalse(NodeCluster.isPortInUse(new IllegalStateException("cannot prepare database inventory_s4")));
    }
}
