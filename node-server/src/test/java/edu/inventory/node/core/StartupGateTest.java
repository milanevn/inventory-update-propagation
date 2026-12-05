package edu.inventory.node.core;

import edu.inventory.node.config.StartupCheckProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Startup gate (docs/thiet-ke.md, section 6 "Khởi động an toàn"). */
class StartupGateTest {

    @Test void closedWhileTheStartupCheckRunsAndOpensOnce() {
        StartupGate gate = new StartupGate(new StartupCheckProperties(true));

        assertFalse(gate.isOpen());
        NodeUnavailableException error = assertThrows(NodeUnavailableException.class, gate::requireOpen);
        assertTrue(error.getMessage().contains("startup check"), error.getMessage());

        gate.open();
        gate.open();
        assertTrue(gate.isOpen());
        assertDoesNotThrow(gate::requireOpen);
    }

    @Test void openFromTheStartWhenTheStartupCheckIsDisabled() {
        StartupGate gate = new StartupGate(new StartupCheckProperties(false));

        assertTrue(gate.isOpen());
        assertDoesNotThrow(gate::requireOpen);
    }

    @Test void startupCheckIsEnabledUnlessConfiguredOtherwise() {
        assertTrue(bind(Map.of()).enabled());
        assertFalse(bind(Map.of("node.startup-check.enabled", "false")).enabled());
    }

    private static StartupCheckProperties bind(Map<String, String> properties) {
        return new Binder(new MapConfigurationPropertySource(properties))
                .bindOrCreate("node.startup-check", StartupCheckProperties.class);
    }
}
