package edu.inventory.node.config;

import edu.inventory.node.config.ClusterProperties.PeerAddress;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ClusterPropertiesTest {

    @Test void normalisesPeerIdsAndParsesAddressesIncludingUnreachablePortOne() {
        ClusterProperties props = new ClusterProperties(Map.of(
                "s1", "localhost:9101",
                " S2 ", "10.0.0.2:9102",
                "s3", "localhost:1"));

        assertEquals(new PeerAddress("localhost", 9101), props.peerAddress("S1"));
        assertEquals(new PeerAddress("10.0.0.2", 9102), props.peerAddress("s2"));
        assertEquals(new PeerAddress("localhost", 1), props.peerAddress("S3"));
    }

    @Test void rejectsMissingOrInvalidPeerConfiguration() {
        ClusterProperties props = new ClusterProperties(Map.of("s1", "localhost:9101"));
        assertThrows(IllegalArgumentException.class, () -> props.peerAddress("S4"));
        assertThrows(IllegalArgumentException.class, () -> props.peerAddress(" "));

        assertThrows(IllegalArgumentException.class, () -> new ClusterProperties(Map.of("s2", "localhost:0")));
        assertThrows(IllegalArgumentException.class, () -> new ClusterProperties(Map.of("s2", "localhost:70000")));
        assertThrows(IllegalArgumentException.class, () -> new ClusterProperties(Map.of("s2", "localhost")));
        assertThrows(IllegalArgumentException.class, () -> new ClusterProperties(Map.of("s2", ":9102")));
        assertThrows(IllegalArgumentException.class, () -> new ClusterProperties(Map.of("s2", "localhost:abc")));
        assertThrows(IllegalArgumentException.class, () -> new ClusterProperties(Map.of("s2", " ")));
    }
}
