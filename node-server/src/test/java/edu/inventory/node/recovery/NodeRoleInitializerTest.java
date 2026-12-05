package edu.inventory.node.recovery;

import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.NodeStateRepository;
import org.junit.jupiter.api.Test;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** {@code NODE_ROLE=PRIMARY} on a fresh database is left to the startup check (docs/thiet-ke.md, section 6). */
class NodeRoleInitializerTest {

    private final NodeStateRepository repository = mock(NodeStateRepository.class);

    @Test void primaryIsLeftToTheStartupCheck() {
        new NodeRoleInitializer(node("PRIMARY"), new StartupCheckProperties(true), repository).afterPropertiesSet();

        verify(repository, never()).initializeRoleIfMissing(anyString());
    }

    @Test void replicaIsStoredAtOnce() {
        when(repository.initializeRoleIfMissing("REPLICA")).thenReturn("REPLICA");

        new NodeRoleInitializer(node("REPLICA"), new StartupCheckProperties(true), repository).afterPropertiesSet();

        verify(repository).initializeRoleIfMissing("REPLICA");
    }

    @Test void primaryIsStoredAtOnceWhenTheCheckIsDisabled() {
        when(repository.initializeRoleIfMissing("PRIMARY")).thenReturn("PRIMARY");

        new NodeRoleInitializer(node("PRIMARY"), new StartupCheckProperties(false), repository).afterPropertiesSet();

        verify(repository).initializeRoleIfMissing("PRIMARY");
    }

    private static NodeProperties node(String role) {
        return new NodeProperties("S1", role, 9101);
    }
}
