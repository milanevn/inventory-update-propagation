package edu.inventory.desktop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class UiConfigTest {
    @Test
    void defaultsToClusterWindowOverAllFourNodes() {
        UiConfig config = UiConfig.from(Map.of());
        assertFalse(config.nodeMode());
        assertEquals(List.of("S1", "S2", "S3", "S4"), List.copyOf(config.nodes().keySet()));
    }

    @Test
    void nodeModeKeepsOnlyTheLocalNodeAndItsAddress() {
        UiConfig config = UiConfig.from(Map.of("UI_MODE", "node", "LOCAL_NODE", "s3", "PEER_S3", "10.0.0.3:9103"));
        assertTrue(config.nodeMode());
        assertEquals("S3", config.localNode());
        assertEquals(Map.of("S3", "10.0.0.3:9103"), config.nodes());
    }

    @Test
    void nodeModeWithoutValidLocalNodeIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> UiConfig.from(Map.of("UI_MODE", "node")));
        assertThrows(IllegalArgumentException.class, () -> UiConfig.from(Map.of("UI_MODE", "node", "LOCAL_NODE", "S5")));
    }

    @Test
    void logFilesFollowTheNodesOfTheWindowInTheConfiguredFolder() {
        UiConfig cluster = UiConfig.from(Map.of("NODE_LOG_DIR", "somewhere"));
        assertEquals(List.of("S1", "S2", "S3", "S4"), List.copyOf(cluster.logFiles().keySet()));
        assertEquals(java.nio.file.Path.of("somewhere", "s3.log"), cluster.logFiles().get("S3"));

        UiConfig node = UiConfig.from(Map.of("UI_MODE", "node", "LOCAL_NODE", "S2"));
        assertEquals(Map.of("S2", java.nio.file.Path.of("logs", "s2.log")), node.logFiles());
    }

    @Test
    void unknownModeIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> UiConfig.from(Map.of("UI_MODE", "web")));
    }
}
