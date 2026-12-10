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

/** T14: S1 and S2 fail together; the freshest of S3/S4 is promoted and the new route replicates writes. */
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
            assertTrue(s3Epoch > s4Epoch || s3Epoch == s4Epoch && s3Seq >= s4Seq);

            PromoteReply promoted = promote(cluster, "S3");
            assertEquals("S3", promoted.getNodeId());
            assertEquals("PRIMARY", cluster.status("S3").getRole());
            assertEquals("S3", promoted.getS4SourceNodeId());
            assertEquals(1, cluster.jdbc("S3").queryForObject(
                    "SELECT count(*) FROM node_state WHERE role = 'PRIMARY'", Integer.class));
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

            long firstPromotedEpoch = cluster.status("S3").getEpoch();
            cluster.stop("S3");
            PromoteReply promotedAgain = promote(cluster, "S4");
            assertEquals("S4", promotedAgain.getNodeId());
            assertTrue(promotedAgain.getNewEpoch() > firstPromotedEpoch);
            assertEquals("PRIMARY", cluster.status("S4").getRole());
            assertEquals(promotedAgain.getNewEpoch(), cluster.jdbc("S4").queryForObject(
                    "SELECT epoch FROM node_state WHERE singleton = TRUE", Long.class));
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
            assertEquals(1, cluster.jdbc("S4").queryForObject(
                    "SELECT count(*) FROM node_state WHERE role = 'PRIMARY'", Integer.class));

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
