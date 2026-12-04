package edu.inventory.node.recovery;

import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.replication.PeerStatusProbe;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/** The startup check never runs in the background when it is disabled by configuration. */
class StartupCheckLifecycleTest {

    @Test void disabledCheckDoesNotStartEvenWithAClosedGate() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        StartupGate closedGate = new StartupGate(new StartupCheckProperties(true));
        StartupCheck check = new StartupCheck(new NodeProperties("S1", "PRIMARY", 9101),
                new StartupCheckProperties(false), nodeState, closedGate, new ClusterProperties(Map.of()),
                mock(PeerStatusProbe.class),
                mock(PlatformTransactionManager.class));

        check.start();

        assertFalse(check.isRunning());
        verifyNoInteractions(nodeState);
        check.stop();
    }
}
