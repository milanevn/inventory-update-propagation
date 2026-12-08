package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.replication.PeerNodeStatus;
import edu.inventory.node.replication.PeerStatusProbe;
import edu.inventory.node.replication.ReplicationTransportException;
import edu.inventory.node.support.AbstractNodeIT;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T25 (part of M2): the startup check decides the role against the peers' {@code GetStatus} and changes
 * {@code node_state} before opening the gate (docs/thiet-ke.md, section 6 "Khởi động an toàn"). Each test
 * builds its own check with a fresh closed gate and scripted peer answers for {@code cluster.peers} S1..S4
 * (a peer missing from {@code answers} or mapped to empty fails like an unreachable one); the context's own
 * gate stays open because {@code AbstractNodeIT} disables the check.
 */
class StartupCheckIT extends AbstractNodeIT {

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;
    @Autowired NodeProperties nodeProperties;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired ClusterProperties cluster;

    private final Map<String, Optional<PeerNodeStatus>> answers = new LinkedHashMap<>();
    private final List<String> asked = new ArrayList<>();
    private StartupGate gate;
    private StartupCheck check;

    @BeforeEach void setUp() {
        reset();
        answers.clear();
        asked.clear();
        gate = new StartupGate(new StartupCheckProperties(true));
        PeerStatusProbe peers = node -> {
            asked.add(node);
            return answers.getOrDefault(node, Optional.empty()).orElseThrow(
                    () -> new ReplicationTransportException(node, "UNAVAILABLE", "GetStatus to " + node + " failed", null));
        };
        check = new StartupCheck(nodeProperties, new StartupCheckProperties(true), nodeState, gate, cluster, peers,
                transactionManager);
    }

    @AfterEach void tearDown() {
        reset();
    }

    /** T25: S1 lost its database while the peers have data: it does not become primary and takes no writes. */
    @Test void freshPrimaryWithAPeerThatHasDataRestoresAsReplicaAndRejectsWrites() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = NULL WHERE singleton = TRUE");
        answers.put("S2", Optional.of(new PeerNodeStatus("S2", "REPLICA", 1, 0, 42, "READY")));
        answers.put("S3", Optional.empty());
        answers.put("S4", Optional.empty());

        assertTrue(check.runOnce());

        NodeState state = nodeState.read();
        assertEquals("REPLICA", state.role());
        assertEquals("RESTORING", state.status());
        assertEquals(0L, state.lastIssuedSeq());
        assertTrue(gate.isOpen());

        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        try {
            StatusRuntimeException error = assertThrows(StatusRuntimeException.class, () -> InventoryServiceGrpc
                    .newBlockingStub(channel)
                    .executeCommand(CommandRequest.newBuilder()
                            .setRequestId(UUID.randomUUID().toString())
                            .setOperation(OperationType.CREATE_PRODUCT)
                            .setProductCode("P-01")
                            .setProductName("Keyboard")
                            .setUnit("pcs")
                            .build()));
            assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
        assertEquals(0L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
    }

    /** A fresh primary waits while a peer does not answer, then takes the role once all answer at seq 0. */
    @Test void freshPrimaryWaitsForEveryPeerThenBecomesPrimary() {
        jdbc.update("UPDATE node_state SET role = NULL WHERE singleton = TRUE");
        answers.put("S2", Optional.of(new PeerNodeStatus("S2", "REPLICA", 1, 0, 0, "READY")));
        answers.put("S3", Optional.empty());
        answers.put("S4", Optional.of(new PeerNodeStatus("S4", "REPLICA", 1, 0, 0, "READY")));

        assertFalse(check.runOnce());
        assertEquals(List.of("S2", "S3", "S4"), asked, "every other node once, not this node (S1)");
        assertNull(nodeState.read().role());
        assertFalse(gate.isOpen());

        answers.put("S3", Optional.of(new PeerNodeStatus("S3", "REPLICA", 1, 0, 0, "READY")));
        assertTrue(check.runOnce());
        assertEquals("PRIMARY", nodeState.read().role());
        assertEquals("READY", nodeState.read().status());
        assertTrue(gate.isOpen());
    }

    /** A stored primary that sees a higher epoch steps down and keeps its data for the lost-update listing. */
    @Test void storedPrimarySeeingAHigherEpochStepsDownToQuarantinedReplica() {
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 7, last_applied_seq = 7 "
                + "WHERE singleton = TRUE");
        answers.put("S2", Optional.of(new PeerNodeStatus("S2", "PRIMARY", 2, 9, 9, "READY")));
        answers.put("S3", Optional.empty());
        answers.put("S4", Optional.empty());

        assertTrue(check.runOnce());

        NodeState state = nodeState.read();
        assertEquals("REPLICA", state.role());
        assertEquals("QUARANTINED", state.status());
        assertEquals(1L, state.epoch());
        assertEquals(7L, state.lastAppliedSeq());
        assertTrue(gate.isOpen());
    }

    /** A replica opens the gate without asking the peers, so a failing peer client cannot hold it (step 3). */
    @Test void replicaOpensTheGateWithoutAskingPeers() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', last_issued_seq = 0, last_applied_seq = 5 WHERE singleton = TRUE");
        PeerStatusProbe failing = node -> {
            throw new IllegalStateException("peers must not be asked");
        };
        StartupCheck replicaCheck = new StartupCheck(nodeProperties, new StartupCheckProperties(true), nodeState, gate,
                cluster, failing, transactionManager);

        assertTrue(replicaCheck.runOnce());

        NodeState state = nodeState.read();
        assertEquals("REPLICA", state.role());
        assertEquals("READY", state.status());
        assertEquals(5L, state.lastAppliedSeq());
        assertTrue(gate.isOpen());
    }

    private void reset() {
        jdbc.update("DELETE FROM operation_log");
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }
}
