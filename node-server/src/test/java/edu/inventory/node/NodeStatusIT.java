package edu.inventory.node;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyType;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.TestChannels;
import io.grpc.ManagedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Example integration test: real Spring context + real PostgreSQL + real gRPC call. Copy this pattern. */
class NodeStatusIT extends AbstractNodeIT {

    @Autowired JdbcTemplate jdbc;

    /** Other IT classes share the TEST database and may leave this row as a replica or in another epoch. */
    @BeforeEach void startAsReadyPrimaryInEpochOne() {
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'READY', epoch = 1 WHERE singleton = TRUE");
    }

    @AfterEach void restoreNodeState() {
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'READY' WHERE singleton = TRUE");
    }

    @Test void flywayCreatesTheV3SchemaWithOneNodeStateRow() {
        List<String> tables = jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'", String.class);
        assertTrue(tables.containsAll(List.of("products", "stock_in", "stock_out", "inventory", "node_state",
                "operation_log", "replication_progress", "processed_requests",
                "replication_policy", "epoch_history")), tables::toString);
        for (String dropped : List.of("snapshot_metadata", "outbox", "replication_batch")) {
            assertFalse(tables.contains(dropped), tables::toString);
        }
        assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM node_state", Integer.class));
    }

    @Test void operationLogRequiresCommittedAtAndProgressHasRetryState() {
        assertEquals("NO", columnNullability("operation_log", "committed_at"));
        assertEquals("NO", columnNullability("replication_progress", "retry_count"));
        assertEquals("YES", columnNullability("replication_progress", "next_retry_at"));
        assertEquals("YES", columnNullability("replication_progress", "last_error"));
        assertEquals(List.of("last_acked_seq", "last_error", "next_retry_at", "peer_id", "retry_count", "updated_at"),
                jdbc.queryForList("SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
                        + "AND table_name = 'replication_progress' ORDER BY column_name", String.class));
    }

    private String columnNullability(String table, String column) {
        return jdbc.queryForObject("SELECT is_nullable FROM information_schema.columns "
                + "WHERE table_schema = 'public' AND table_name = ? AND column_name = ?", String.class, table, column);
    }

    @Test void configuredRoleIsStoredInNodeStateOnFirstStart() {
        Map<String, Object> row = jdbc.queryForMap("SELECT role, status FROM node_state WHERE singleton = TRUE");
        assertEquals("PRIMARY", row.get("role"));
        assertEquals("READY", row.get("status"));
    }

    @Test void replicationPolicyHasDefaultsAndRejectsOutOfRangeValues() {
        Map<String, Object> policy = jdbc.queryForMap("SELECT delay_seconds, batch_size, config_version FROM replication_policy");
        assertEquals(5, policy.get("delay_seconds"));
        assertEquals(3, policy.get("batch_size"));
        assertEquals(1L, policy.get("config_version"));
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update("UPDATE replication_policy SET delay_seconds = 3601"));
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update("UPDATE replication_policy SET batch_size = 0"));
        assertThrows(DataIntegrityViolationException.class,
                () -> jdbc.update("UPDATE replication_policy SET batch_size = 101"));
    }

    @Test void getStatusAnswersOverGrpc() throws InterruptedException {
        NodeStatusReply reply = getStatus();
        assertEquals("S1", reply.getNodeId());
        assertEquals("PRIMARY", reply.getRole());
        assertEquals(1, reply.getEpoch());
        assertEquals("READY", reply.getStatus());
    }

    @Test void getStatusReportsRoleAndStatusFromNodeStateNotFromConfiguration() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = 'REPLICA', status = 'QUARANTINED' WHERE singleton = TRUE");

        NodeStatusReply reply = getStatus();

        assertEquals("REPLICA", reply.getRole());
        assertEquals("QUARANTINED", reply.getStatus());
    }

    @Test void getStatusAnswersWhenRoleIsNull() throws InterruptedException {
        jdbc.update("UPDATE node_state SET role = NULL WHERE singleton = TRUE");

        NodeStatusReply reply = getStatus();

        assertEquals("S1", reply.getNodeId());
        assertEquals("", reply.getRole());
        assertEquals("READY", reply.getStatus());
    }

    /** GetStatus reports the policy stored on the node: the defaults, then the values of an accepted UpdatePolicy. */
    @Test void getStatusReportsThePolicyInEffect() throws InterruptedException {
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        Map<String, Object> before = jdbc.queryForMap(
                "SELECT last_issued_seq, last_applied_seq FROM node_state WHERE singleton = TRUE");
        long seqBefore = ((Number) before.get("last_issued_seq")).longValue();
        List<UUID> requestIds = List.of(UUID.randomUUID(), UUID.randomUUID());
        try {
            NodeStatusReply defaults = getStatus();
            assertEquals(5, defaults.getDelaySeconds());
            assertEquals(3, defaults.getBatchSize());

            ManagedChannel channel = TestChannels.local(grpcPort());
            try {
                var client = NodeServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
                assertTrue(client.updatePolicy(PolicyUpdateRequest.newBuilder().setPolicyType(PolicyType.DELAY_SECONDS)
                        .setNewValue(12).setAdminRequestId(requestIds.get(0).toString()).build()).getAccepted());
                assertTrue(client.updatePolicy(PolicyUpdateRequest.newBuilder().setPolicyType(PolicyType.BATCH_SIZE)
                        .setNewValue(4).setAdminRequestId(requestIds.get(1).toString()).build()).getAccepted());
            } finally {
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }

            NodeStatusReply updated = getStatus();
            assertEquals(12, updated.getDelaySeconds());
            assertEquals(4, updated.getBatchSize());
        } finally {
            // Shared TEST database: put back the defaults and the node's position, drop what the two updates wrote.
            // processed_requests first: it references the operation_log rows of the two updates.
            for (UUID id : requestIds) {
                jdbc.update("DELETE FROM processed_requests WHERE request_id = ?", id);
            }
            jdbc.update("DELETE FROM operation_log WHERE seq > ?", seqBefore);
            jdbc.update("DELETE FROM replication_progress");
            jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
            jdbc.update("UPDATE node_state SET last_issued_seq = ?, last_applied_seq = ? WHERE singleton = TRUE",
                    before.get("last_issued_seq"), before.get("last_applied_seq"));
        }
    }

    private NodeStatusReply getStatus() throws InterruptedException {
        ManagedChannel channel = TestChannels.local(grpcPort());
        try {
            return NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }
}
