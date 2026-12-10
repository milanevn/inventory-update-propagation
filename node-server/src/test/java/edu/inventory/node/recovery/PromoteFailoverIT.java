package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.support.NodeCluster;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** T14: promotes the selected S3/S4 candidate over gRPC after S1/S2 fail, then verifies the new route. */
class PromoteFailoverIT {

    @Test void promotesS3OnTieAndContinuesBatchRouteToS4() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3", "S4")) {
            seedThreeBusinessEvents(cluster);
            cluster.clock().advance(Duration.ofSeconds(5));
            cluster.awaitLastAppliedSeq("S3", 3);
            cluster.awaitLastAppliedSeq("S4", 3);
            assertEquals(cluster.status("S3").getLastAppliedSeq(), cluster.status("S4").getLastAppliedSeq());

            cluster.stop("S1");
            cluster.stop("S2");
            long s3Epoch = cluster.status("S3").getEpoch();
            long s4Epoch = cluster.status("S4").getEpoch();
            long s3Seq = cluster.status("S3").getLastAppliedSeq();
            long s4Seq = cluster.status("S4").getLastAppliedSeq();
            assertEquals(s3Epoch, s4Epoch);
            assertEquals(s3Seq, s4Seq);

            PromoteReply promoted = promote(cluster, "S3");
            assertEquals("S3", promoted.getNodeId());
            assertEquals("PRIMARY", cluster.status("S3").getRole());
            assertEquals("S3", promoted.getS4SourceNodeId());
            cluster.stop("S3");
            cluster.restart("S3");
            assertEquals("PRIMARY", cluster.status("S3").getRole());
            assertEquals(promoted.getNewEpoch(), cluster.status("S3").getEpoch());
            cluster.clock().advance(Duration.ofSeconds(2));

            cluster.execute("S3", NodeCluster.createProduct("T14-S3", "T14 S3 route"));
            cluster.execute("S3", NodeCluster.stockIn("T14-S3", 7));
            cluster.execute("S3", NodeCluster.stockOut("T14-S3", 2));
            long latest = cluster.status("S3").getLastIssuedSeq();
            cluster.awaitLastAppliedSeq("S4", latest);
            assertEquals(cluster.inventory("S3", "T14-S3").getQuantity(),
                    cluster.inventory("S4", "T14-S3").getQuantity());
            assertEquals(latest, cluster.status("S4").getLastAppliedSeq());
            cluster.stop("S4");
            cluster.restart("S4");
            assertEquals("REPLICA", cluster.status("S4").getRole());
            assertEquals(latest, cluster.status("S4").getLastAppliedSeq());

        }
    }

    @Test void promotesS4AfterS3AndAllocatesAHigherEpoch() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3", "S4")) {
            seedThreeBusinessEvents(cluster);
            cluster.clock().advance(Duration.ofSeconds(5));
            cluster.awaitLastAppliedSeq("S3", 3);
            cluster.awaitLastAppliedSeq("S4", 3);
            cluster.stop("S1");
            cluster.stop("S2");

            PromoteReply first = promote(cluster, "S3");
            cluster.execute("S3", NodeCluster.createProduct("T14-SECOND", "T14 second promote"));
            cluster.execute("S3", NodeCluster.stockIn("T14-SECOND", 2));
            cluster.execute("S3", NodeCluster.stockOut("T14-SECOND", 1));
            cluster.awaitLastAppliedSeq("S4", cluster.status("S3").getLastIssuedSeq());
            cluster.stop("S3");

            PromoteReply second = promote(cluster, "S4");
            assertEquals("S3", first.getNodeId());
            assertEquals("S4", second.getNodeId());
            assertTrue(second.getNewEpoch() > first.getNewEpoch());
            assertEquals("PRIMARY", cluster.status("S4").getRole());
            assertEquals(second.getNewEpoch(), cluster.status("S4").getEpoch());
        }
    }

    @Test void promotesS4WhenItsBatchIsAheadAndContinuesDelayedRouteToS3() {
        try (NodeCluster cluster = NodeCluster.start("S1", "S2", "S3", "S4")) {
            seedThreeBusinessEvents(cluster);
            cluster.awaitLastAppliedSeq("S4", 3);
            assertEquals(0, cluster.status("S3").getLastAppliedSeq());

            cluster.stop("S1");
            cluster.stop("S2");
            assertTrue(cluster.status("S4").getLastAppliedSeq() > cluster.status("S3").getLastAppliedSeq());

            PromoteReply promoted = promote(cluster, "S4");
            assertEquals("S4", promoted.getNodeId());
            assertEquals("PRIMARY", cluster.status("S4").getRole());
            assertEquals("S4", promoted.getS4SourceNodeId());
            cluster.execute("S4", NodeCluster.createProduct("T14-S4", "T14 S4 route"));
            cluster.execute("S4", NodeCluster.stockIn("T14-S4", 5));
            assertEquals(0, cluster.status("S3").getLastAppliedSeq());
            cluster.clock().advance(Duration.ofSeconds(5));
            long latest = cluster.status("S4").getLastIssuedSeq();
            cluster.awaitLastAppliedSeq("S3", latest);
            assertEquals(cluster.inventory("S4", "T14-S4").getQuantity(),
                    cluster.inventory("S3", "T14-S4").getQuantity());
            assertEquals(latest, cluster.status("S3").getLastAppliedSeq());
        }
    }

    private static void seedThreeBusinessEvents(NodeCluster cluster) {
        cluster.execute(NodeCluster.createProduct("T14-BASE", "T14 base"));
        cluster.execute(NodeCluster.stockIn("T14-BASE", 10));
        cluster.execute(NodeCluster.stockOut("T14-BASE", 1));
        assertEquals(3, cluster.status("S1").getLastIssuedSeq());
    }

    private static PromoteReply promote(NodeCluster cluster, String nodeId) {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", cluster.grpcPort(nodeId))
                .usePlaintext().build();
        try {
            long expectedEpoch = cluster.status(nodeId).getEpoch();
            return NodeServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                    .promote(PromoteRequest.newBuilder().setExpectedEpoch(expectedEpoch).build());
        } finally {
            channel.shutdownNow();
        }
    }
}
