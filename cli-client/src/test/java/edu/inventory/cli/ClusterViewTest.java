package edu.inventory.cli;

import edu.inventory.cli.ClusterView.PrimaryChoice;
import edu.inventory.cli.ClusterView.PromotePlan;
import edu.inventory.cli.NodeStatusCli.TargetStatus;
import edu.inventory.contracts.v1.NodeStatusReply;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterViewTest {

    @Test void choosesPrimaryWithHighestEpochAndIgnoresOldPrimary() {
        PrimaryChoice choice = ClusterView.choosePrimary(List.of(
                node("S1", "PRIMARY", 1, 12, "READY"),
                node("S2", "PRIMARY", 6, 11, "READY"),
                node("S3", "REPLICA", 6, 11, "READY"),
                TargetStatus.failure("host:9104", "UNAVAILABLE")));

        assertEquals("S2", assertInstanceOf(PrimaryChoice.Found.class, choice).primary().reply().getNodeId());
    }

    /** T24: two PRIMARY nodes in the same epoch must stop every write. */
    @Test void twoPrimariesInSameEpochAreAmbiguous() {
        PrimaryChoice choice = ClusterView.choosePrimary(List.of(
                node("S1", "PRIMARY", 5, 12, "READY"),
                node("S2", "PRIMARY", 5, 11, "READY"),
                node("S3", "PRIMARY", 3, 9, "READY")));

        PrimaryChoice.Ambiguous ambiguous = assertInstanceOf(PrimaryChoice.Ambiguous.class, choice);
        assertEquals(5, ambiguous.epoch());
        assertEquals(List.of("S1", "S2"), ambiguous.primaries().stream().map(s -> s.reply().getNodeId()).toList());
    }

    @Test void noPrimaryWhenNoNodeAnswersAsPrimary() {
        assertInstanceOf(PrimaryChoice.NoPrimary.class, ClusterView.choosePrimary(List.of(
                TargetStatus.failure("host:9101", "UNAVAILABLE"),
                node("S2", "REPLICA", 1, 4, "READY"))));
    }

    @Test void promoteIsRefusedWhileAPrimaryAnswers() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S1", "PRIMARY", 1, 10, "READY"),
                node("S2", "REPLICA", 1, 10, "READY")));

        assertTrue(assertInstanceOf(PromotePlan.Refused.class, plan).reason().contains("S1"));
    }

    @Test void quarantinedPrimaryDoesNotBlockPromoteButIsReportedAsLeftOut() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S1", "PRIMARY", 1, 12, "QUARANTINED"),
                node("S2", "REPLICA", 1, 10, "READY"),
                node("S3", "REPLICA", 1, 9, "READY")));

        PromotePlan.Candidate candidate = assertInstanceOf(PromotePlan.Candidate.class, plan);
        assertEquals("S2", candidate.node().reply().getNodeId());
        assertTrue(candidate.reason().contains("WARNING") && candidate.reason().contains("S1(epoch=1, applied=12)"));
    }

    @Test void notReadyNodeWithSameProgressIsNotReportedAsLeftOut() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S1", "PRIMARY", 1, 10, "QUARANTINED"),
                node("S2", "REPLICA", 1, 10, "READY"),
                node("S3", "REPLICA", 1, 10, "RESTORING")));

        assertFalse(assertInstanceOf(PromotePlan.Candidate.class, plan).reason().contains("WARNING"));
    }

    @Test void readyPrimaryWithLowerEpochDoesNotBlockPromote() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S1", "PRIMARY", 1, 12, "READY"),
                node("S2", "REPLICA", 6, 14, "READY")));

        assertEquals("S2", assertInstanceOf(PromotePlan.Candidate.class, plan).node().reply().getNodeId());
    }

    /** Only a READY REPLICA accepts Promote: an old PRIMARY ahead is reported as left out, not chosen. */
    @Test void oldReadyPrimaryIsNotACandidateButIsReportedAsLeftOut() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S1", "REPLICA", 1, 10, "READY"),
                node("S2", "PRIMARY", 2, 11, "QUARANTINED"),
                node("S3", "PRIMARY", 1, 12, "READY")));

        PromotePlan.Candidate candidate = assertInstanceOf(PromotePlan.Candidate.class, plan);
        assertEquals("S1", candidate.node().reply().getNodeId());
        assertTrue(candidate.reason().contains("not eligible") && candidate.reason().contains("S3 PRIMARY READY"),
                candidate.reason());
        assertTrue(candidate.reason().contains("WARNING") && candidate.reason().contains("S3(epoch=1, applied=12)"),
                candidate.reason());
    }

    @Test void promoteIsRefusedWhenOnlyOldPrimaryIsReady() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S1", "PRIMARY", 1, 12, "READY"),
                node("S2", "PRIMARY", 2, 11, "QUARANTINED"),
                node("S3", "REPLICA", 2, 11, "RESTORING")));

        assertTrue(assertInstanceOf(PromotePlan.Refused.class, plan).reason().contains("no READY REPLICA"));
    }

    @Test void restoringPrimaryDoesNotBlockPromote() {
        assertInstanceOf(PromotePlan.Candidate.class, ClusterView.planPromote(List.of(
                node("S1", "PRIMARY", 1, 12, "RESTORING"),
                node("S2", "REPLICA", 1, 12, "READY"))));
    }

    @Test void promotePicksHighestEpochThenSeqAmongReadyNodes() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                TargetStatus.failure("host:9101", "UNAVAILABLE"),
                node("S2", "REPLICA", 1, 104, "READY"),
                node("S3", "REPLICA", 1, 100, "READY"),
                node("S4", "REPLICA", 1, 200, "QUARANTINED")));

        PromotePlan.Candidate candidate = assertInstanceOf(PromotePlan.Candidate.class, plan);
        assertEquals("S2", candidate.node().reply().getNodeId());
        assertTrue(candidate.reason().contains("S4 REPLICA QUARANTINED"), candidate.reason());
        assertTrue(candidate.reason().contains("host:9101 no answer"), candidate.reason());

        PromotePlan newerEpoch = ClusterView.planPromote(List.of(
                node("S3", "REPLICA", 1, 50, "READY"),
                node("S4", "REPLICA", 6, 40, "READY")));
        assertEquals("S4", assertInstanceOf(PromotePlan.Candidate.class, newerEpoch).node().reply().getNodeId());
    }

    @Test void promoteTieGoesToS2ThenS3ThenS4() {
        PromotePlan plan = ClusterView.planPromote(List.of(
                node("S4", "REPLICA", 1, 7, "READY"),
                node("S3", "REPLICA", 1, 7, "READY"),
                node("S2", "REPLICA", 1, 7, "READY")));
        PromotePlan.Candidate candidate = assertInstanceOf(PromotePlan.Candidate.class, plan);
        assertEquals("S2", candidate.node().reply().getNodeId());
        assertTrue(candidate.reason().contains("tie broken"), candidate.reason());

        PromotePlan withoutS2 = ClusterView.planPromote(List.of(
                node("S4", "REPLICA", 1, 7, "READY"),
                node("S3", "REPLICA", 1, 7, "READY")));
        assertEquals("S3", assertInstanceOf(PromotePlan.Candidate.class, withoutS2).node().reply().getNodeId());
    }

    @Test void promoteIsRefusedWithoutReadyNode() {
        assertInstanceOf(PromotePlan.Refused.class, ClusterView.planPromote(List.of(
                node("S2", "REPLICA", 1, 7, "RESTORING"),
                TargetStatus.failure("host:9103", "UNAVAILABLE"))));
    }

    @Test void nodeAddressesComeFromPeerVariables() {
        Map<String, String> nodes = NodeAddresses.fromEnvironment(Map.of("PEER_S2", " 10.0.0.2:9102 ", "PEER_S3", ""));

        assertEquals(List.of("localhost:9101", "10.0.0.2:9102", "localhost:9103", "localhost:9104"),
                List.copyOf(nodes.values()));
        assertEquals("10.0.0.2:9102", NodeAddresses.resolve(nodes, "s2"));
        assertEquals("other:9200", NodeAddresses.resolve(nodes, "other:9200"));
    }

    private static TargetStatus node(String id, String role, long epoch, long applied, String status) {
        return TargetStatus.success("host:" + id, NodeStatusReply.newBuilder()
                .setNodeId(id).setRole(role).setEpoch(epoch)
                .setLastIssuedSeq("PRIMARY".equals(role) ? applied : 0).setLastAppliedSeq(applied)
                .setStatus(status).build());
    }
}
