package edu.inventory.cli;

import edu.inventory.cli.NodeStatusCli.TargetStatus;
import edu.inventory.contracts.v1.NodeStatusReply;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeStatusCliTest {

    @Test void computesLagFromSinglePrimaryAndClampsReadSkewToZero() {
        TargetStatus s1 = TargetStatus.success("localhost:9101", reply("S1", "PRIMARY", 1, 10, 10, "READY"));
        TargetStatus s2 = TargetStatus.success("localhost:9102", reply("S2", "REPLICA", 1, 0, 11, "READY"));
        TargetStatus s3 = TargetStatus.success("localhost:9103", reply("S3", "REPLICA", 1, 0, 7, "READY"));
        TargetStatus s4 = TargetStatus.failure("localhost:9104", "UNAVAILABLE io exception");

        Optional<NodeStatusReply> primary = NodeStatusCli.selectPrimary(List.of(s1, s2, s3, s4));

        assertTrue(primary.isPresent());
        assertEquals("S1", primary.get().getNodeId());
        assertEquals("localhost:9101 -> node=S1 role=PRIMARY epoch=1 issued=10 applied=10 lag=0 status=READY",
                NodeStatusCli.formatLine(s1, primary));
        assertEquals("localhost:9102 -> node=S2 role=REPLICA epoch=1 issued=0 applied=11 lag=0 status=READY",
                NodeStatusCli.formatLine(s2, primary));
        assertEquals("localhost:9103 -> node=S3 role=REPLICA epoch=1 issued=0 applied=7 lag=3 status=READY",
                NodeStatusCli.formatLine(s3, primary));
        assertEquals("localhost:9104 -> UNAVAILABLE io exception", NodeStatusCli.formatLine(s4, primary));
    }

    @Test void marksOldPrimaryAsStaleEvenBeforeAndAfterStepDown() {
        TargetStatus oldPrimaryStillPrimary = TargetStatus.success("localhost:9101",
                reply("S1", "PRIMARY", 1, 12, 12, "READY"));
        TargetStatus newPrimary = TargetStatus.success("localhost:9102",
                reply("S2", "PRIMARY", 2, 11, 11, "READY"));
        TargetStatus oldPrimarySteppedDownWithLostWrites = TargetStatus.success("localhost:9101",
                reply("S1", "REPLICA", 1, 12, 12, "READY"));

        Optional<NodeStatusReply> primary = NodeStatusCli.selectPrimary(List.of(oldPrimaryStillPrimary, newPrimary));

        assertTrue(primary.isPresent());
        assertEquals("S2", primary.get().getNodeId());
        assertEquals("localhost:9101 -> node=S1 role=PRIMARY epoch=1 issued=12 applied=12 lag=stale status=READY",
                NodeStatusCli.formatLine(oldPrimaryStillPrimary, primary));
        assertEquals("localhost:9102 -> node=S2 role=PRIMARY epoch=2 issued=11 applied=11 lag=0 status=READY",
                NodeStatusCli.formatLine(newPrimary, primary));
        assertEquals("localhost:9101 -> node=S1 role=REPLICA epoch=1 issued=12 applied=12 lag=stale status=READY",
                NodeStatusCli.formatLine(oldPrimarySteppedDownWithLostWrites, primary));
    }

    @Test void showsUnavailableLagAndUnassignedRoleWhenNoPrimaryAnswered() {
        TargetStatus s2 = TargetStatus.success("localhost:9102", reply("S2", "", 1, 0, 3, "RESTORING"));

        Optional<NodeStatusReply> primary = NodeStatusCli.selectPrimary(List.of(s2));

        assertTrue(primary.isEmpty());
        assertEquals("localhost:9102 -> node=S2 role=UNASSIGNED epoch=1 issued=0 applied=3 lag=n/a status=RESTORING",
                NodeStatusCli.formatLine(s2, primary));
    }

    @Test void showsNoLagWhenTwoNodesArePrimaryInTheSameEpoch() {
        TargetStatus s1 = TargetStatus.success("localhost:9101", reply("S1", "PRIMARY", 2, 12, 12, "READY"));
        TargetStatus s2 = TargetStatus.success("localhost:9102", reply("S2", "PRIMARY", 2, 11, 11, "READY"));
        TargetStatus s3 = TargetStatus.success("localhost:9103", reply("S3", "REPLICA", 2, 0, 10, "READY"));

        Optional<NodeStatusReply> primary = NodeStatusCli.selectPrimary(List.of(s1, s2, s3));

        assertTrue(primary.isEmpty());
        assertEquals("localhost:9103 -> node=S3 role=REPLICA epoch=2 issued=0 applied=10 lag=n/a status=READY",
                NodeStatusCli.formatLine(s3, primary));
    }

    @Test void returnsFailureInsteadOfThrowingOnInvalidTarget() throws InterruptedException {
        TargetStatus invalid = NodeStatusCli.fetchStatus("");

        assertFalse(invalid.isSuccess());
        assertTrue(invalid.error().startsWith("INVALID_ARGUMENT "), invalid.error());
    }

    private static NodeStatusReply reply(String nodeId, String role, long epoch, long issued, long applied, String status) {
        return NodeStatusReply.newBuilder()
                .setNodeId(nodeId)
                .setRole(role)
                .setEpoch(epoch)
                .setLastIssuedSeq(issued)
                .setLastAppliedSeq(applied)
                .setStatus(status)
                .build();
    }
}
