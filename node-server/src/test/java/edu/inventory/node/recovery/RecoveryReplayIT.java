package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.support.NodeCluster;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static edu.inventory.node.support.NodeCluster.createProduct;
import static edu.inventory.node.support.NodeCluster.stockIn;
import static edu.inventory.node.support.NodeCluster.stockOut;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T12 (part of M2): end-to-end multi-node recovery tests covering:
 * <ol>
 *   <li>Replica DB loss (S3) while S1 is temporarily down (Spring startup is not blocked; {@code GetStatus}
 *       answers {@code RESTORING}), followed by replay respecting S3 delay (FR-04).</li>
 *   <li>Tampered inventory on S3 detected by the 30 s periodic check on {@link edu.inventory.node.support.MutableClock},
 *       quarantined, then automatically transitioned {@code QUARANTINED -> RESTORING -> READY} once the primary
 *       is reachable.</li>
 *   <li>S4 replay stopping at the last complete batch, keeping any incomplete tail for normal batch shipping.</li>
 * </ol>
 */
class RecoveryReplayIT {

    /**
     * T12 (DB loss of S3 + FR-04 delay on replay): S3 wipes its DB and restarts while S1 is stopped
     * (starts without blocking and reports RESTORING); when S1 returns, S3 replays only due events and
     * catches up to the remaining delayed event once S3 delay expires.
     */
    @Test void lostDatabaseS3ReplaysOnlyDueEventsAndCompletesLaterWhenDelayExpires() throws InterruptedException {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            assertTrue(cluster.execute(createProduct("P-01", "Laptop")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-01", 10)).getCommitted());
            assertTrue(cluster.execute(stockOut("P-01", 4)).getCommitted());

            // Advance 5 s so seq 1..3 are due for S3 and applied there.
            cluster.clock().advance(Duration.ofSeconds(5));
            cluster.awaitLastAppliedSeq("S3", 3);

            // Seq 4 is committed at T0 + 5 s (not due yet for S3 under default 5 s delay).
            assertTrue(cluster.execute(stockIn("P-01", 5)).getCommitted());

            // Simulate S3 losing its database while S1 is temporarily down.
            cluster.stop("S3");
            cluster.stop("S1");
            cluster.wipeDatabase("S3");

            // Restart S3 without S1: Spring startup must not block; S3 reports RESTORING and refuses reads/promote.
            cluster.restart("S3");
            NodeStatusReply restoringStatus = await("S3 starts as RESTORING")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(20))
                    .ignoreException(StatusRuntimeException.class)
                    .until(() -> cluster.status("S3"), s -> s.getLastAppliedSeq() == 0);
            assertEquals("RESTORING", restoringStatus.getStatus());
            assertEquals("REPLICA", restoringStatus.getRole());

            StatusRuntimeException readErr = assertThrows(StatusRuntimeException.class,
                    () -> cluster.inventory("S3", "P-01"));
            assertEquals(Status.Code.UNAVAILABLE, readErr.getStatus().getCode());

            ManagedChannel s3Channel = ManagedChannelBuilder.forAddress("localhost", cluster.grpcPort("S3"))
                    .usePlaintext().build();
            try {
                StatusRuntimeException promoteErr = assertThrows(StatusRuntimeException.class, () ->
                        NodeServiceGrpc.newBlockingStub(s3Channel)
                                .promote(PromoteRequest.newBuilder().setExpectedEpoch(1).build()));
                assertEquals(Status.Code.UNAVAILABLE, promoteErr.getStatus().getCode());
            } finally {
                s3Channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }

            // Bring S1 back: S3 replays seq 1..3 (due), leaves delayed seq 4, becomes READY and serves stock = 6.
            cluster.restart("S1");
            cluster.awaitReady("S3");
            assertEquals(3L, cluster.status("S3").getLastAppliedSeq());
            assertEquals(6L, cluster.inventory("S3", "P-01").getQuantity());

            // Advance clock 5 s + past retry backoff so S1 delivers the delayed seq 4 normally.
            cluster.clock().advance(Duration.ofSeconds(35));
            cluster.awaitLastAppliedSeq("S3", 4);
            assertEquals(11L, cluster.inventory("S3", "P-01").getQuantity());
        }
    }

    /**
     * T12 (tampered stock on S3): periodic check after 30 s isolates S3 ({@code QUARANTINED});
     * while S1 is unreachable S3 remains {@code QUARANTINED}; once S1 is reachable S3 clears data,
     * replays from S1 and restores stock to {@code READY}.
     */
    @Test void tamperedInventoryS3QuarantinesAfter30SecondsThenAutoRecoversViaReplay() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3")) {
            assertTrue(cluster.execute(createProduct("P-02", "Monitor")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-02", 12)).getCommitted());
            assertTrue(cluster.execute(stockOut("P-02", 5)).getCommitted());

            cluster.clock().advance(Duration.ofSeconds(5));
            cluster.awaitLastAppliedSeq("S3", 3);
            assertEquals(7L, cluster.inventory("S3", "P-02").getQuantity());

            // Tamper S3 stock and take S1 down briefly so QUARANTINED stays observable before recovery.
            cluster.stop("S1");
            cluster.jdbc("S3").update("UPDATE inventory SET quantity = 999 WHERE product_code = 'P-02'");

            // Clock is already at T0 + 5 s; advance 24 s (total 29 s since startup check): not due yet.
            cluster.clock().advance(Duration.ofSeconds(24));
            assertFalse(cluster.bean("S3", InvariantMonitor.class).runIfDue());
            assertEquals("READY", cluster.status("S3").getStatus());

            // Advance 1 s (total 30 s): InvariantMonitor detects mismatch and quarantines S3.
            cluster.clock().advance(Duration.ofSeconds(1));
            await("S3 becomes QUARANTINED after 30 s invariant check")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(50))
                    .until(() -> cluster.status("S3").getStatus(), "QUARANTINED"::equals);

            StatusRuntimeException readErr = assertThrows(StatusRuntimeException.class,
                    () -> cluster.inventory("S3", "P-02"));
            assertEquals(Status.Code.UNAVAILABLE, readErr.getStatus().getCode());

            // Bring S1 back: S3 automatically transitions QUARANTINED -> RESTORING -> READY with repaired stock.
            cluster.restart("S1");
            await("S3 recovers to READY with valid stock")
                    .atMost(NodeCluster.DEFAULT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(50))
                    .until(() -> {
                        NodeStatusReply st = cluster.status("S3");
                        return "READY".equals(st.getStatus()) && st.getLastAppliedSeq() == 3;
                    });
            assertEquals(7L, cluster.inventory("S3", "P-02").getQuantity());
        }
    }

    /**
     * S4 replay: fetches only up to the last complete batch (default {@code batchSize = 3}), becomes
     * {@code READY}, and later catches up on the remaining incomplete events once the batch completes.
     */
    @Test void lostDatabaseS4ReplaysOnlyUpToLastCompleteBatch() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S4")) {
            // 5 business events: seq 1..3 form batch 1; seq 4..5 stay pending on S2.
            assertTrue(cluster.execute(createProduct("P-03", "Keyboard")).getCommitted());
            assertTrue(cluster.execute(stockIn("P-03", 10)).getCommitted());
            assertTrue(cluster.execute(stockIn("P-03", 5)).getCommitted());
            cluster.awaitLastAppliedSeq("S4", 3);

            assertTrue(cluster.execute(stockIn("P-03", 4)).getCommitted());
            assertTrue(cluster.execute(stockIn("P-03", 6)).getCommitted());
            cluster.awaitLastAppliedSeq("S2", 5);
            assertEquals(3L, cluster.status("S4").getLastAppliedSeq());

            // Wipe S4 DB and restart: S4 must replay only 1..3 (the complete batch) and return READY.
            cluster.stop("S4");
            cluster.wipeDatabase("S4");
            cluster.restart("S4");

            cluster.awaitReady("S4");
            assertEquals(3L, cluster.status("S4").getLastAppliedSeq());
            assertEquals(15L, cluster.inventory("S4", "P-03").getQuantity());

            // Commit event 6 to finish batch 2 (4..6): S2 delivers it to S4 normally.
            assertTrue(cluster.execute(stockIn("P-03", 5)).getCommitted());
            cluster.clock().advance(Duration.ofSeconds(35));
            cluster.awaitLastAppliedSeq("S4", 6);
            assertEquals(30L, cluster.inventory("S4", "P-03").getQuantity());
        }
    }
}
