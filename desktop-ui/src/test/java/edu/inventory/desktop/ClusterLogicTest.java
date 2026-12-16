package edu.inventory.desktop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.desktop.ClusterLogic.NodeStatus;
import edu.inventory.desktop.ClusterLogic.PrimaryChoice;
import edu.inventory.desktop.ClusterLogic.PromotePlan;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ClusterLogicTest {
    private static NodeStatus node(String id, String role, String status, long epoch, long issued, long applied) {
        return new NodeStatus(id, "localhost:" + id, NodeStatusReply.newBuilder().setNodeId(id).setRole(role)
                .setStatus(status).setEpoch(epoch).setLastIssuedSeq(issued).setLastAppliedSeq(applied).build(), null);
    }

    private static NodeStatus down(String id) {
        return new NodeStatus(id, "localhost:" + id, null, "UNAVAILABLE");
    }

    @Test
    void choosesTheOnlyPrimary() {
        List<NodeStatus> all = List.of(node("S1", "PRIMARY", "READY", 1, 5, 5), node("S2", "REPLICA", "READY", 1, 0, 5));
        assertEquals("S1", assertInstanceOf(PrimaryChoice.Found.class, ClusterLogic.choosePrimary(all)).primary().nodeId());
    }

    @Test
    void twoPrimariesInTheSameEpochAreAmbiguous() {
        List<NodeStatus> all = List.of(node("S1", "PRIMARY", "READY", 2, 5, 5), node("S2", "PRIMARY", "READY", 2, 5, 5));
        assertInstanceOf(PrimaryChoice.Ambiguous.class, ClusterLogic.choosePrimary(all));
    }

    @Test
    void anOlderPrimaryIsIgnored() {
        List<NodeStatus> all = List.of(node("S1", "PRIMARY", "READY", 1, 5, 5), node("S2", "PRIMARY", "READY", 2, 6, 6));
        assertEquals("S2", assertInstanceOf(PrimaryChoice.Found.class, ClusterLogic.choosePrimary(all)).primary().nodeId());
    }

    @Test
    void noPrimaryWhenNoneAnswers() {
        assertInstanceOf(PrimaryChoice.NoPrimary.class, ClusterLogic.choosePrimary(List.of(down("S1"), down("S2"))));
    }

    @Test
    void lagIsPrimaryIssuedMinusAppliedAndEmptyForThePrimaryItself() {
        NodeStatus primary = node("S1", "PRIMARY", "READY", 1, 10, 10);
        NodeStatus replica = node("S3", "REPLICA", "READY", 1, 0, 7);
        assertEquals(Optional.of(3L), ClusterLogic.lag(replica, Optional.of(primary)));
        assertEquals(Optional.empty(), ClusterLogic.lag(primary, Optional.of(primary)));
        assertEquals(Optional.empty(), ClusterLogic.lag(down("S4"), Optional.of(primary)));
    }

    @Test
    void promoteIsRefusedWhileAServingPrimaryAnswers() {
        List<NodeStatus> all = List.of(node("S1", "PRIMARY", "READY", 1, 5, 5), node("S2", "REPLICA", "READY", 1, 0, 5));
        assertInstanceOf(PromotePlan.Refused.class, ClusterLogic.planPromote(all));
    }

    @Test
    void promotesTheMostUpToDateReplicaAndBreaksTiesBySNumber() {
        List<NodeStatus> all = List.of(down("S1"), node("S2", "REPLICA", "READY", 1, 0, 5),
                node("S3", "REPLICA", "READY", 1, 0, 5), node("S4", "REPLICA", "READY", 1, 0, 3));
        assertEquals("S2", assertInstanceOf(PromotePlan.Candidate.class, ClusterLogic.planPromote(all)).node().nodeId());
        List<NodeStatus> s3Ahead = List.of(down("S1"), node("S2", "REPLICA", "READY", 1, 0, 4),
                node("S3", "REPLICA", "READY", 1, 0, 5), node("S4", "REPLICA", "READY", 1, 0, 3));
        assertEquals("S3", assertInstanceOf(PromotePlan.Candidate.class, ClusterLogic.planPromote(s3Ahead)).node().nodeId());
    }

    @Test
    void warnsWhenANonEligibleNodeIsAhead() {
        List<NodeStatus> all = List.of(down("S1"), node("S2", "REPLICA", "READY", 1, 0, 3),
                node("S3", "REPLICA", "QUARANTINED", 1, 0, 9));
        PromotePlan.Candidate plan = assertInstanceOf(PromotePlan.Candidate.class, ClusterLogic.planPromote(all));
        assertEquals("S2", plan.node().nodeId());
        assertTrue(plan.reason().contains("CẢNH BÁO"));
    }

    @Test
    void promoteIsRefusedWithoutAReadyReplica() {
        assertInstanceOf(PromotePlan.Refused.class, ClusterLogic.planPromote(List.of(down("S1"), down("S2"))));
    }

    @Test
    void stockOutAboveTheStockIsAPlainSentence() {
        assertEquals("Không đủ tồn: VPP-001 còn 25, yêu cầu xuất 99999. Không ghi gì.",
                ClusterLogic.commandError("FAILED_PRECONDITION", "Not enough stock for VPP-001: have 25, requested 99999"));
    }

    @Test
    void otherErrorsKeepCodeAndServerText() {
        assertEquals("Lỗi: FAILED_PRECONDITION node is not primary",
                ClusterLogic.commandError("FAILED_PRECONDITION", "node is not primary"));
        assertEquals("Lỗi: UNAVAILABLE", ClusterLogic.commandError("UNAVAILABLE", null));
    }
}
