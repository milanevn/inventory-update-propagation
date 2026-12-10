package edu.inventory.node.replication;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.support.NodeCluster;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static edu.inventory.node.support.NodeCluster.createProduct;
import static edu.inventory.node.support.NodeCluster.stockIn;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Multi-node integration tests for route handover after {@code Promote} when a replica received a
 * lost write from an isolated old primary (TV2-05, acceptance scenario T26; docs/thiet-ke.md
 * section 4 "Tuyến lan truyền" &amp; "Áp dụng tại replica", section 6 "Promote").
 *
 * <p>Covers the orders in which {@code S3} can see the two histories:
 * <ol>
 *   <li>{@code S2} hands over while {@code S3} is still at {@code start_seq - 1}; {@code S1}'s lost write
 *       then reaches {@code S3} before {@code S2}'s delayed {@code EPOCH_START}: {@code CONFLICT},
 *       {@code S3} becomes {@code QUARANTINED}.</li>
 *   <li>{@code S3} already holds the lost write when {@code S2} hands over: {@code S2} must rewind its
 *       cursor to {@code min(last_applied_seq, start_seq - 1)} so that {@code EPOCH_START} is sent
 *       again and the divergence is detected: {@code CONFLICT}, {@code QUARANTINED}.</li>
 *   <li>{@code EPOCH_START} reaches {@code S3} first: {@code S3} moves to epoch 2 and rejects the lost
 *       write with {@code STALE_EPOCH}.</li>
 * </ol>
 */
@ExtendWith(OutputCaptureExtension.class)
class RouteHandoverConflictIT {

    private static final Duration DEFAULT_S3_DELAY = Duration.ofSeconds(5);

    /**
     * T26 (CONFLICT, lost write arrives after the handover): S1 is isolated from S2 while S1 -> S3 and
     * S2 -> S3 stay connected. S1 commits a lost write at seq 3 (t = +1 s) before S2 is promoted to
     * epoch 2 with EPOCH_START at start_seq = 3 (t = +3 s). S2 hands over right after the promote, when
     * S3 has applied only seq 2, so its cursor is 2. At t = +6 s S1's delay expires first and S3 applies
     * the lost write; at t = +8 s S2 sends EPOCH_START at seq 3 and S3 detects CONFLICT.
     */
    @Test void lostWriteReachingS3BeforeDelayedEpochStartQuarantinesS3()
            throws InterruptedException {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            // 1. Baseline history seq 1..2 reaches both S2 (immediate) and S3 (after 5 s delay).
            assertTrue(cluster.execute(createProduct("P-26", "Router")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-26", 10)).getCommitted());
            cluster.awaitLastAppliedSeq("S2", 2);
            awaitAckedSeq(cluster, "S1", "S2", 2);

            cluster.clock().advance(DEFAULT_S3_DELAY);
            cluster.awaitLastAppliedSeq("S3", 2);
            awaitAckedSeq(cluster, "S1", "S3", 2);
            assertEquals(10L, cluster.inventory("S3", "P-26").getQuantity());

            // 2. Partition S1 <-> S2 while keeping S1 <-> S3 and S2 <-> S3 reachable.
            partitionTwoWay(cluster, "S1", "S2");

            // 3. t = +1 s: isolated old primary S1 commits a write at seq 3 (due on S3 at t = +6 s).
            cluster.clock().advance(Duration.ofSeconds(1));
            CommandReply lostWrite = cluster.execute("S1", stockIn("P-26", 50));
            assertTrue(lostWrite.getCommitted());
            assertEquals(1L, lostWrite.getEpoch());
            assertEquals(3L, lostWrite.getSeq());

            // 4. t = +3 s: promote S2 to epoch 2 (EPOCH_START at start_seq = 3) and commit seq 4 on S2
            //    (due on S3 at t = +8 s, after S1's lost write).
            cluster.clock().advance(Duration.ofSeconds(2));
            PromoteReply promoted = promoteNode(cluster, "S2", 1L);
            assertEquals(2L, promoted.getNewEpoch());
            assertEquals(3L, promoted.getStartSeq());
            assertEquals("S2", promoted.getS4SourceNodeId());

            CommandReply newPrimaryWrite = cluster.execute("S2", stockIn("P-26", 7));
            assertTrue(newPrimaryWrite.getCommitted());
            assertEquals(2L, newPrimaryWrite.getEpoch());
            assertEquals(4L, newPrimaryWrite.getSeq());
            assertEquals(17L, cluster.inventory("S2", "P-26").getQuantity());
            assertEquals(2L, cluster.status("S3").getLastAppliedSeq());

            // 5. t = +6 s: S1 -> S3 delay expires while S2 -> S3 is still in its 5 s delay window.
            //    S3 (still at epoch 1) accepts and applies S1's lost write at seq 3.
            cluster.clock().advance(Duration.ofSeconds(3));
            cluster.awaitLastAppliedSeq("S3", 3);
            awaitAckedSeq(cluster, "S1", "S3", 3);
            assertEquals(1L, cluster.status("S3").getEpoch());
            assertEquals(60L, cluster.inventory("S3", "P-26").getQuantity());

            // 6. t = +8 s: S2 -> S3 delay expires. S2's cursor is still 2 (set right after the promote), so
            //    it sends [seq 3 EPOCH_START, seq 4 STOCK_IN] at epoch 2 and S3 detects CONFLICT at seq 3.
            cluster.clock().advance(Duration.ofSeconds(2));
            NodeStatusReply quarantinedS3 = awaitQuarantined(cluster, "S3", 2L);

            // S3 did not apply seq 4 from the conflicting batch and refuses client reads while quarantined.
            assertEquals(3L, quarantinedS3.getLastAppliedSeq());
            StatusRuntimeException unavailableRead = assertThrows(StatusRuntimeException.class,
                    () -> cluster.inventory("S3", "P-26"));
            assertEquals(Status.Code.UNAVAILABLE, unavailableRead.getStatus().getCode());

            // The cursor stays at start_seq - 1: S3 never acknowledged EPOCH_START.
            awaitConflictRecorded(cluster, "S2", "S3", 2L);

            // TODO(TV2-05 after PR #40 merges): extend this test to assert that ReplayWorker moves S3
            // from QUARANTINED -> RESTORING -> READY via FetchEvents from S2 and converges to stock = 17.
        }
    }

    /**
     * T26 (CONFLICT, lost write arrives before the handover): S3 has already applied S1's lost write at
     * seq 3 when S2 becomes its source with EPOCH_START at start_seq = 3. S2 must set its cursor to
     * min(3, 3 - 1) = 2 and send EPOCH_START again. Starting from S3's last_applied_seq would skip
     * EPOCH_START and leave S3 READY with the lost 50 units.
     */
    @Test void handoverRewindsToEpochStartWhenS3AlreadyHoldsLostWrite() throws InterruptedException {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            assertTrue(cluster.execute(createProduct("P-26C", "Hub")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-26C", 10)).getCommitted());
            cluster.awaitLastAppliedSeq("S2", 2);
            cluster.clock().advance(DEFAULT_S3_DELAY);
            cluster.awaitLastAppliedSeq("S3", 2);
            awaitAckedSeq(cluster, "S1", "S3", 2);

            // 1. S2 is cut off from both peers: it can neither see S3's position nor hand over yet.
            partitionTwoWay(cluster, "S1", "S2");
            partitionTwoWay(cluster, "S2", "S3");

            // 2. S1's lost write at seq 3 reaches S3.
            assertEquals(3L, cluster.execute("S1", stockIn("P-26C", 50)).getSeq());
            cluster.clock().advance(DEFAULT_S3_DELAY);
            cluster.awaitLastAppliedSeq("S3", 3);
            assertEquals(60L, cluster.inventory("S3", "P-26C").getQuantity());

            // 3. S2 is promoted at the same seq and commits seq 4.
            assertEquals(3L, promoteNode(cluster, "S2", 1L).getStartSeq());
            assertEquals(4L, cluster.execute("S2", stockIn("P-26C", 7)).getSeq());

            // 4. S2 -> S3 heals. Advance past S3's delay and the longest retry backoff (30 s + 20% jitter).
            cluster.bean("S2", GrpcReplicationTransport.class)
                    .overridePeerChannelForTest("S3", "localhost", cluster.grpcPort("S3"));
            cluster.clock().advance(Duration.ofSeconds(40));

            NodeStatusReply quarantinedS3 = awaitQuarantined(cluster, "S3", 2L);
            assertEquals(3L, quarantinedS3.getLastAppliedSeq());
            awaitConflictRecorded(cluster, "S2", "S3", 2L);
        }
    }

    /**
     * T26 (STALE_EPOCH branch): if S2 is promoted before S1 commits its isolated write, S2's delayed
     * EPOCH_START reaches S3 first, advancing S3 to epoch 2; when S1's 5 s delay later expires, S3
     * immediately rejects S1's lost write with STALE_EPOCH and keeps S2's stock unchanged.
     */
    @Test void isolatedOldPrimaryWriteArrivingAfterEpochStartIsRejectedWithStaleEpoch(CapturedOutput output)
            throws InterruptedException {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            assertTrue(cluster.execute(createProduct("P-26B", "Switch")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-26B", 10)).getCommitted());
            cluster.awaitLastAppliedSeq("S2", 2);
            cluster.clock().advance(DEFAULT_S3_DELAY);
            cluster.awaitLastAppliedSeq("S3", 2);
            awaitAckedSeq(cluster, "S1", "S3", 2);

            partitionTwoWay(cluster, "S1", "S2");

            // 1. t = +1 s: S2 is promoted to epoch 2 (start_seq = 3) and commits seq 4 (due on S3 at t = +6 s).
            cluster.clock().advance(Duration.ofSeconds(1));
            PromoteReply promoted = promoteNode(cluster, "S2", 1L);
            assertEquals(2L, promoted.getNewEpoch());
            assertEquals(3L, promoted.getStartSeq());
            assertEquals(4L, cluster.execute("S2", stockIn("P-26B", 7)).getSeq());

            // 2. t = +3 s: isolated S1 commits a lost write at seq 3 (due on S3 at t = +8 s).
            cluster.clock().advance(Duration.ofSeconds(2));
            CommandReply lostWrite = cluster.execute("S1", stockIn("P-26B", 50));
            assertTrue(lostWrite.getCommitted());
            assertEquals(1L, lostWrite.getEpoch());
            assertEquals(3L, lostWrite.getSeq());

            // 3. t = +6 s: S2 -> S3 expires first; S3 applies seq 3..4 at epoch 2 (stock = 17).
            cluster.clock().advance(Duration.ofSeconds(3));
            cluster.awaitLastAppliedSeq("S3", 4);
            awaitAckedSeq(cluster, "S2", "S3", 4);
            assertEquals(2L, cluster.status("S3").getEpoch());
            assertEquals("READY", cluster.status("S3").getStatus());
            assertEquals(17L, cluster.inventory("S3", "P-26B").getQuantity());

            // 4. t = +8 s: S1 -> S3 delay expires; S1 attempts to send seq 3 (epoch 1) and S3 rejects
            //    it with STALE_EPOCH, leaving S3 READY with stock = 17.
            cluster.clock().advance(Duration.ofSeconds(2));
            await("S1 observes STALE_EPOCH from S3")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(50))
                    .until(() -> output.getOut().contains("node_id=S1 send failed destination=S3")
                            && output.getOut().contains("status=STALE_EPOCH"));

            NodeStatusReply s3After = cluster.status("S3");
            assertEquals("READY", s3After.getStatus());
            assertEquals(2L, s3After.getEpoch());
            assertEquals(4L, s3After.getLastAppliedSeq());
            assertEquals(17L, cluster.inventory("S3", "P-26B").getQuantity());
            assertEquals(2L, ackedSeq(cluster, "S1", "S3"));
        }
    }

    private static NodeStatusReply awaitQuarantined(NodeCluster cluster, String nodeId, long epoch) {
        return await(nodeId + " detects CONFLICT at start_seq and becomes QUARANTINED")
                .atMost(NodeCluster.DEFAULT_TIMEOUT)
                .pollInterval(Duration.ofMillis(50))
                .ignoreException(StatusRuntimeException.class)
                .until(() -> cluster.status(nodeId),
                        st -> "QUARANTINED".equals(st.getStatus()) && st.getEpoch() == epoch);
    }

    private static void awaitConflictRecorded(NodeCluster cluster, String sourceNode, String destination,
                                              long expectedCursor) {
        ReplicationProgress progress = await(sourceNode + " records CONFLICT pause for " + destination)
                .atMost(NodeCluster.DEFAULT_TIMEOUT)
                .pollInterval(Duration.ofMillis(50))
                .until(() -> cluster.bean(sourceNode, ReplicationProgressRepository.class).find(destination),
                        p -> p.lastError() != null && p.lastError().startsWith("CONFLICT:"));
        assertEquals(expectedCursor, progress.lastAckedSeq());
    }

    private static void partitionTwoWay(NodeCluster cluster, String nodeA, String nodeB) {
        cluster.bean(nodeA, GrpcReplicationTransport.class).overridePeerChannelForTest(nodeB, "localhost", 1);
        cluster.bean(nodeB, GrpcReplicationTransport.class).overridePeerChannelForTest(nodeA, "localhost", 1);
    }

    private static PromoteReply promoteNode(NodeCluster cluster, String nodeId, long expectedEpoch)
            throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", cluster.grpcPort(nodeId))
                .usePlaintext()
                .build();
        try {
            return NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .promote(PromoteRequest.newBuilder().setExpectedEpoch(expectedEpoch).build());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    private static void awaitAckedSeq(NodeCluster cluster, String sourceNode, String destination, long seq) {
        await(sourceNode + " cursor for " + destination + " = " + seq)
                .atMost(NodeCluster.DEFAULT_TIMEOUT)
                .pollInterval(Duration.ofMillis(50))
                .until(() -> ackedSeq(cluster, sourceNode, destination) == seq);
    }

    private static long ackedSeq(NodeCluster cluster, String sourceNode, String destination) {
        return cluster.jdbc(sourceNode).queryForObject(
                "SELECT COALESCE(MAX(last_acked_seq), 0) FROM replication_progress WHERE peer_id = ?",
                Long.class, destination);
    }
}
