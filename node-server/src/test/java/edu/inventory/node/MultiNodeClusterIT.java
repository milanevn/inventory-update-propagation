package edu.inventory.node;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.node.replication.RetryBackoff;
import edu.inventory.node.support.NodeCluster;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static edu.inventory.node.support.NodeCluster.createProduct;
import static edu.inventory.node.support.NodeCluster.stockIn;
import static edu.inventory.node.support.NodeCluster.stockOut;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Example of {@link NodeCluster}: several real nodes in one JVM calling each other over gRPC.
 * Copy this pattern for scenarios that need more than one node.
 */
class MultiNodeClusterIT {

    /** Longer than any retry wait: {@link RetryBackoff#MAX_DELAY_MS} plus its jitter. */
    private static final Duration PAST_MAX_BACKOFF = Duration.ofMillis(
            Math.round(RetryBackoff.MAX_DELAY_MS * (1 + RetryBackoff.JITTER_RATIO)) + 1_000);

    @Test void fourNodesStartAndAnswerGetStatusWithTheirEpochOneRoles() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3", "S4")) {
            for (String id : List.of("S1", "S2", "S3", "S4")) {
                NodeStatusReply status = cluster.status(id);
                assertEquals(id, status.getNodeId());
                assertEquals("S1".equals(id) ? "PRIMARY" : "REPLICA", status.getRole());
                assertEquals(1, status.getEpoch());
                assertEquals(0, status.getLastAppliedSeq());
                assertEquals("READY", status.getStatus());
            }
        }
    }

    /**
     * T03: commands committed on S1 reach S2 over real gRPC through S1's replication worker; S2 applies
     * them in seq order, answers reads with the same data, still refuses writes, and S1's cursor for S2
     * reaches the last seq.
     */
    @Test void commandsCommittedOnS1PropagateImmediatelyToS2() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2")) {
            assertTrue(cluster.execute(createProduct("P-01", "Keyboard")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-01", 10)).getCommitted());
            CommandReply last = cluster.execute(stockOut("P-01", 4));
            assertTrue(last.getCommitted());
            assertEquals(3, last.getSeq());

            NodeStatusReply s2 = cluster.awaitLastAppliedSeq("S2", 3);

            assertEquals(3, s2.getLastAppliedSeq());
            assertEquals(6, cluster.inventory("S2", "P-01").getQuantity());
            assertEquals(cluster.inventory("S1", "P-01").getQuantity(), cluster.inventory("S2", "P-01").getQuantity());
            awaitAckedSeq(cluster, "S2", 3);
            StatusRuntimeException rejected = assertThrows(StatusRuntimeException.class,
                    () -> cluster.execute("S2", stockIn("P-01", 1)));
            assertEquals(Status.Code.FAILED_PRECONDITION, rejected.getStatus().getCode());
        }
    }

    /**
     * T03 (S2 down, then back): a command committed while S2 is stopped stays behind S1's cursor and
     * reaches S2 once it runs again on the same port and database.
     */
    @Test void stoppedReplicaReceivesMissedEventsAfterRestart() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2")) {
            cluster.execute(createProduct("P-02", "Mouse"));
            cluster.awaitLastAppliedSeq("S2", 1);
            awaitAckedSeq(cluster, "S2", 1);

            cluster.stop("S2");
            assertEquals(2, cluster.execute(stockIn("P-02", 7)).getSeq());
            assertEquals(1, ackedSeq(cluster, "S2"));

            cluster.restart("S2");
            // S1 backed off while S2 was down; the retry wait is measured on the node clock, which stands
            // still. Move it past the longest backoff on every poll, so an attempt that still fails right
            // after the restart (and schedules another retry) cannot leave the test waiting for nothing.
            NodeStatusReply s2 = await("S2 catches up to seq 2 after restart")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(200))
                    .ignoreException(StatusRuntimeException.class)
                    .until(() -> {
                        cluster.clock().advance(PAST_MAX_BACKOFF);
                        return cluster.status("S2");
                    }, reply -> reply.getLastAppliedSeq() >= 2);

            assertEquals(2, s2.getLastAppliedSeq());
            assertEquals(7, cluster.inventory("S2", "P-02").getQuantity());
            awaitAckedSeq(cluster, "S2", 2);
        }
    }

    private static void awaitAckedSeq(NodeCluster cluster, String destination, long seq) {
        await("S1 cursor for " + destination + " = " + seq)
                .atMost(NodeCluster.DEFAULT_TIMEOUT)
                .pollInterval(Duration.ofMillis(50))
                .until(() -> ackedSeq(cluster, destination) == seq);
    }

    private static long ackedSeq(NodeCluster cluster, String destination) {
        return cluster.jdbc("S1").queryForObject(
                "SELECT COALESCE(MAX(last_acked_seq), 0) FROM replication_progress WHERE peer_id = ?",
                Long.class, destination);
    }
}
