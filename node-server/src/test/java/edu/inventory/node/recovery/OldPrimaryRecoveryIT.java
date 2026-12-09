package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.replication.ReplicationWorker;
import edu.inventory.node.replication.RetryBackoff;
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
import static edu.inventory.node.support.NodeCluster.stockOut;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T15 &amp; T24: end-to-end multi-node tests for an old primary returning after a promote
 * (docs/thiet-ke.md, section 6 "Primary cũ quay lại"):
 * <ol>
 *   <li>On restart with {@code StartupCheck} enabled, S1 steps down to {@code REPLICA}, logs its
 *       lost updates before wiping, replays from the new primary S2, rejects direct writes and
 *       receives subsequent writes immediately.</li>
 *   <li>While running (no safe-startup check, simulating a healed network partition), S1 receives
 *       {@code STALE_EPOCH} / newer-epoch {@code ApplyEvents}, steps down immediately, stops taking
 *       writes, logs lost updates, wipes and replays from S2.</li>
 *   <li>Non-consecutive epoch promotion (T24: S1 epoch 1 -&gt; S3 epoch 3, skipping epoch 2): S1 finds
 *       {@code start_seq} of the next epoch (3) in S3's history and discards/logs lost events cleanly.</li>
 * </ol>
 */
@ExtendWith(OutputCaptureExtension.class)
class OldPrimaryRecoveryIT {

    /** Longer than any retry wait: {@link RetryBackoff#MAX_DELAY_MS} plus its jitter. */
    private static final Duration PAST_MAX_BACKOFF = Duration.ofMillis(
            Math.round(RetryBackoff.MAX_DELAY_MS * (1 + RetryBackoff.JITTER_RATIO)) + 1_000);

    /** T15: S1 restarts after S2 is promoted to epoch 2, logs lost writes, wipes, replays and receives immediately. */
    @Test void restartedOldPrimaryStepsDownLogsLostUpdatesReplaysAndReceivesImmediately(CapturedOutput output)
            throws Exception {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            assertTrue(cluster.execute(createProduct("P-01", "Laptop")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-01", 10)).getCommitted());
            cluster.awaitLastAppliedSeq("S2", 2);

            // Isolate S1's outbound replication and commit two local-only writes before S1 stops.
            cluster.bean("S1", ReplicationWorker.class).stop();
            CommandReply lost1 = cluster.execute("S1", stockIn("P-01", 50));
            CommandReply lost2 = cluster.execute("S1", stockOut("P-01", 5));
            assertTrue(lost1.getCommitted());
            assertTrue(lost2.getCommitted());
            assertEquals(3L, lost1.getSeq());
            assertEquals(4L, lost2.getSeq());
            assertEquals(55L, cluster.inventory("S1", "P-01").getQuantity());
            assertEquals(10L, cluster.inventory("S2", "P-01").getQuantity());

            cluster.stop("S1");

            // Promote S2 to epoch 2 (start_seq = 3) and commit seq 4 on S2 -> stock becomes 17.
            PromoteReply promoted = promoteNode(cluster, "S2", 1L);
            assertEquals(2L, promoted.getNewEpoch());
            assertEquals(3L, promoted.getStartSeq());
            CommandReply newPrimaryWrite = cluster.execute("S2", stockIn("P-01", 7));
            assertTrue(newPrimaryWrite.getCommitted());
            assertEquals(4L, newPrimaryWrite.getSeq());
            assertEquals(17L, cluster.inventory("S2", "P-01").getQuantity());

            // Restart S1 with safe startup enabled: step 2 sees epoch 2, steps down, logs lost writes, replays.
            cluster.restart("S1", true);

            await("S1 recovers as READY REPLICA at epoch 2, seq 4")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(50))
                    .ignoreException(StatusRuntimeException.class)
                    .until(() -> {
                        NodeStatusReply st = cluster.status("S1");
                        return "REPLICA".equals(st.getRole())
                                && "READY".equals(st.getStatus())
                                && st.getEpoch() == 2L
                                && st.getLastAppliedSeq() >= 4L;
                    });

            assertEquals(17L, cluster.inventory("S1", "P-01").getQuantity());
            assertEquals(0L, cluster.status("S1").getLastIssuedSeq());

            // Direct writes to old primary S1 are refused with FAILED_PRECONDITION.
            StatusRuntimeException rejected = assertThrows(StatusRuntimeException.class,
                    () -> cluster.execute("S1", stockIn("P-01", 1)));
            assertEquals(Status.Code.FAILED_PRECONDITION, rejected.getStatus().getCode());

            // Both lost writes were logged and printed BEFORE clearing local data.
            String logs = output.getOut();
            int lost1Idx = logs.indexOf("LOST UPDATE epoch=1 seq=3 type=STOCK_IN event_id=" + lost1.getEventId());
            int lost2Idx = logs.indexOf("LOST UPDATE epoch=1 seq=4 type=STOCK_OUT event_id=" + lost2.getEventId());
            int clearedIdx = logs.indexOf("node_id=S1 cleared old-primary data");
            assertTrue(lost1Idx >= 0, "lost1 not printed in logs");
            assertTrue(lost2Idx >= 0, "lost2 not printed in logs");
            assertTrue(clearedIdx > lost1Idx && clearedIdx > lost2Idx,
                    "lost updates must be logged before clearing data");

            // Subsequent write on new primary S2 propagates immediately to S1 once S2's backoff expires
            // (S2 backed off while S1 was stopped/recovering, and MutableClock stands still; decision 19).
            CommandReply afterRecovery = cluster.execute("S2", stockOut("P-01", 2));
            assertTrue(afterRecovery.getCommitted());
            assertEquals(5L, afterRecovery.getSeq());
            await("S1 receives seq 5 immediately from new primary S2")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(100))
                    .ignoreException(StatusRuntimeException.class)
                    .until(() -> {
                        cluster.clock().advance(PAST_MAX_BACKOFF);
                        return cluster.status("S1");
                    }, reply -> reply.getLastAppliedSeq() >= 5L);
            assertEquals(15L, cluster.inventory("S1", "P-01").getQuantity());
        }
    }

    /** T15 (running old primary observes STALE_EPOCH / higher epoch without safe-startup check): steps down immediately. */
    @Test void runningOldPrimaryStepsDownOnStaleEpochStopsWritesAndReplaysFromNewPrimary(CapturedOutput output)
            throws Exception {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2")) {
            assertTrue(cluster.execute(createProduct("P-02", "Monitor")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-02", 10)).getCommitted());
            cluster.awaitLastAppliedSeq("S2", 2);

            cluster.bean("S1", ReplicationWorker.class).stop();
            CommandReply lost = cluster.execute("S1", stockIn("P-02", 99));
            assertTrue(lost.getCommitted());
            assertEquals(3L, lost.getSeq());

            cluster.stop("S1");
            PromoteReply promoted = promoteNode(cluster, "S2", 1L);
            assertEquals(2L, promoted.getNewEpoch());
            assertEquals(3L, promoted.getStartSeq());
            assertTrue(cluster.execute("S2", stockIn("P-02", 4)).getCommitted());

            // Bring S1 back WITHOUT startup check so S1 starts running as stale PRIMARY (epoch 1),
            // mimicking a network partition healing while S1 kept running.
            cluster.restart("S1", false);

            await("running stale S1 steps down on STALE_EPOCH and replays to READY at epoch 2")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(50))
                    .ignoreException(StatusRuntimeException.class)
                    .until(() -> {
                        NodeStatusReply st = cluster.status("S1");
                        return "REPLICA".equals(st.getRole())
                                && "READY".equals(st.getStatus())
                                && st.getEpoch() == 2L
                                && st.getLastAppliedSeq() >= 4L;
                    });

            assertEquals(14L, cluster.inventory("S1", "P-02").getQuantity());
            StatusRuntimeException rejected = assertThrows(StatusRuntimeException.class,
                    () -> cluster.execute("S1", stockIn("P-02", 1)));
            assertEquals(Status.Code.FAILED_PRECONDITION, rejected.getStatus().getCode());

            String logs = output.getOut();
            assertTrue(logs.contains("node_id=S1 stepping down PRIMARY -> REPLICA (QUARANTINED)"),
                    "running S1 must step down on stale epoch");
            int lostIdx = logs.indexOf("LOST UPDATE epoch=1 seq=3 type=STOCK_IN event_id=" + lost.getEventId());
            int clearedIdx = logs.indexOf("node_id=S1 cleared old-primary data");
            assertTrue(lostIdx >= 0 && clearedIdx > lostIdx, "lost update must be logged before clearing data");
        }
    }

    /** T15 + T24: S3 is promoted to epoch 3 (skipping epoch 2); S1 uses epoch 3's start_seq to drop lost writes. */
    @Test void oldPrimaryHandlesNonConsecutiveNextEpochWhenS3IsPromoted(CapturedOutput output) throws Exception {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            assertTrue(cluster.execute(createProduct("P-03", "Keyboard")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-03", 20)).getCommitted());
            cluster.clock().advance(Duration.ofSeconds(5));
            cluster.awaitLastAppliedSeq("S3", 2);

            cluster.bean("S1", ReplicationWorker.class).stop();
            CommandReply lost = cluster.execute("S1", stockIn("P-03", 77));
            assertTrue(lost.getCommitted());
            assertEquals(3L, lost.getSeq());

            cluster.stop("S1");
            cluster.stop("S2");

            PromoteReply promoted = promoteNode(cluster, "S3", 1L);
            assertEquals(3L, promoted.getNewEpoch());
            assertEquals(3L, promoted.getStartSeq());
            assertTrue(cluster.execute("S3", stockOut("P-03", 5)).getCommitted());

            cluster.restart("S1", true);

            await("S1 recovers from S3 at epoch 3, seq 4")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(50))
                    .ignoreException(StatusRuntimeException.class)
                    .until(() -> {
                        NodeStatusReply st = cluster.status("S1");
                        return "REPLICA".equals(st.getRole())
                                && "READY".equals(st.getStatus())
                                && st.getEpoch() == 3L
                                && st.getLastAppliedSeq() >= 4L;
                    });

            assertEquals(15L, cluster.inventory("S1", "P-03").getQuantity());
            String logs = output.getOut();
            assertTrue(logs.contains("next_epoch=3 cutoff_start_seq=3"),
                    "must resolve next epoch 3 (skipping 2) from S3's epoch history");
            int lostIdx = logs.indexOf("LOST UPDATE epoch=1 seq=3 type=STOCK_IN event_id=" + lost.getEventId());
            int clearedIdx = logs.indexOf("node_id=S1 cleared old-primary data");
            assertTrue(lostIdx >= 0 && clearedIdx > lostIdx, "lost update must be logged before clearing data");
        }
    }

    private static PromoteReply promoteNode(NodeCluster cluster, String nodeId, long expectedEpoch)
            throws InterruptedException {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", cluster.grpcPort(nodeId))
                .usePlaintext().build();
        try {
            return NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .promote(PromoteRequest.newBuilder().setExpectedEpoch(expectedEpoch).build());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }
}
