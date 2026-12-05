package edu.inventory.node.recovery;

import edu.inventory.node.core.NodeState;
import edu.inventory.node.recovery.StartupCheck.Outcome;
import edu.inventory.node.replication.PeerNodeStatus;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Role decision of the startup check (docs/thiet-ke.md, section 6 "Khởi động an toàn", steps 1-3). */
class StartupDecisionTest {

    private static final String SELF = "S1";
    private static final NodeState FRESH = new NodeState(null, 1, 0, 0, "READY");
    private static final NodeState STORED_PRIMARY = new NodeState("PRIMARY", 1, 7, 7, "READY");
    private static final NodeState STORED_REPLICA = new NodeState("REPLICA", 1, 0, 7, "READY");

    @Test void freshPrimaryBecomesPrimaryOnlyWhenEveryPeerAnswersAtSeqZero() {
        assertEquals(Outcome.BECOME_PRIMARY, StartupCheck.decide(SELF, FRESH, answers(peer("S2", 1, 0), peer("S3", 1, 0), peer("S4", 1, 0))));
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, FRESH, answers(peer("S2", 1, 0), down("S3"), peer("S4", 1, 0))));
    }

    @Test void freshPrimaryRestoresAsReplicaAsSoonAsOnePeerHasData() {
        assertEquals(Outcome.RESTORE_AS_REPLICA, StartupCheck.decide(SELF, FRESH, answers(peer("S2", 1, 5), down("S3"), down("S4"))));
    }

    @Test void storedPrimaryStepsDownWhenAPeerKnowsAHigherEpoch() {
        assertEquals(Outcome.STEP_DOWN, StartupCheck.decide(SELF, STORED_PRIMARY, answers(peer("S2", 2, 9), down("S3"), down("S4"))));
    }

    @Test void storedPrimaryKeepsItsRoleWhenNoAnsweringPeerHasAHigherEpoch() {
        assertEquals(Outcome.KEEP, StartupCheck.decide(SELF, STORED_PRIMARY, answers(peer("S2", 1, 7), down("S3"), peer("S4", 1, 3))));
    }

    @Test void storedPrimaryWaitsUntilAtLeastOnePeerAnswers() {
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, STORED_PRIMARY, answers(down("S2"), down("S3"), down("S4"))));
    }

    @Test void replicaNeedsNoPeer() {
        assertEquals(Outcome.KEEP, StartupCheck.decide(SELF, STORED_REPLICA, answers(down("S2"), down("S3"), down("S4"))));
    }

    @Test void emptyPeerListNeverMakesANodePrimary() {
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, FRESH, Map.of()));
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, STORED_PRIMARY, Map.of()));
    }

    @Test void ownEntryIsNotCountedAsAPeer() {
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, FRESH, answers(peer("S1", 1, 0))));
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, STORED_PRIMARY, answers(peer("s1", 1, 7), down("S2"))));
        assertEquals(Outcome.WAIT, StartupCheck.decide(SELF, FRESH, answers(peer("S1", 1, 0), down("S2"))));
    }

    @SafeVarargs
    private static Map<String, Optional<PeerNodeStatus>> answers(Map.Entry<String, Optional<PeerNodeStatus>>... entries) {
        Map<String, Optional<PeerNodeStatus>> answers = new LinkedHashMap<>();
        for (Map.Entry<String, Optional<PeerNodeStatus>> entry : entries) {
            answers.put(entry.getKey(), entry.getValue());
        }
        return answers;
    }

    private static Map.Entry<String, Optional<PeerNodeStatus>> peer(String id, long epoch, long lastAppliedSeq) {
        return Map.entry(id, Optional.of(new PeerNodeStatus(id, "REPLICA", epoch, 0, lastAppliedSeq, "READY")));
    }

    private static Map.Entry<String, Optional<PeerNodeStatus>> down(String id) {
        return Map.entry(id, Optional.empty());
    }
}
