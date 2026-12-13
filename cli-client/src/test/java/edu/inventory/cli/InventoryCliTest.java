package edu.inventory.cli;

import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.PolicyType;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs the CLI against fake nodes on free local ports. Unreachable nodes use port 1 (connection refused). */
class InventoryCliTest {
    private static final String DOWN = "localhost:1";
    /** CLUSTER_TOKEN given to the CLI under test, so no test depends on the environment of the machine. */
    private static final String TOKEN = "cli-test-token";

    private final List<FakeNode> started = new ArrayList<>();
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();
    private String token = TOKEN;
    private final List<Duration> sleeps = new ArrayList<>();

    @AfterEach void stopNodes() throws InterruptedException {
        for (FakeNode node : started) {
            node.close();
        }
    }

    @Test void helpListsEveryCommand() throws Exception {
        assertEquals(InventoryCli.OK, run(Map.of(), "--help"));
        for (String command : List.of("status", "create", "stock-in", "stock-out", "inventory", "set-delay",
                "set-batch", "promote", "--request-id", "--node")) {
            assertTrue(out().contains(command), command);
        }
    }

    @Test void invalidUsageExitsWithTwoAndSendsNothing() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 0, "READY");
        Map<String, String> nodes = Map.of("S1", s1.target());

        assertEquals(InventoryCli.USAGE, run(nodes));
        assertEquals(InventoryCli.USAGE, run(nodes, "sell", "P-01"));
        assertEquals(InventoryCli.USAGE, run(nodes, "stock-in", "P-01"));
        assertEquals(InventoryCli.USAGE, run(nodes, "stock-in", "P-01", "ten"));
        assertEquals(InventoryCli.USAGE, run(nodes, "set-delay", "3", "--node", "S1"));
        assertEquals(InventoryCli.USAGE, run(nodes, "promote", "--node", "S1"));
        assertEquals(InventoryCli.USAGE, run(nodes, "promote", "--request-id", "x"));
        assertEquals(InventoryCli.USAGE, run(nodes, "create", "P-01", "Pen", "--force"));
        assertTrue(s1.commands.isEmpty());
        assertTrue(err().contains("--help"));
    }

    @Test void writesGoToThePrimaryWithHighestEpoch() throws Exception {
        FakeNode oldPrimary = start("S1", "PRIMARY", 1, 12, "READY");
        FakeNode s2 = start("S2", "PRIMARY", 6, 11, "READY");
        FakeNode s3 = start("S3", "REPLICA", 6, 11, "READY");

        int code = run(Map.of("S1", oldPrimary.target(), "S2", s2.target(), "S3", s3.target(), "S4", DOWN),
                "create", "P-01", "Pen", "box");

        assertEquals(InventoryCli.OK, code, err());
        assertTrue(oldPrimary.commands.isEmpty());
        CommandRequest sent = s2.commands.get(0);
        assertEquals(OperationType.CREATE_PRODUCT, sent.getOperation());
        assertEquals("Pen", sent.getProductName());
        assertEquals("box", sent.getUnit());
        assertTrue(out().contains("request_id=" + sent.getRequestId()), out());
        assertTrue(out().contains("committed: node=" + s2.target() + " epoch=6 seq=1"), out());
    }

    @Test void retriesKeepTheSameRequestId() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 0, "READY");
        s1.writeFailures.add(Status.UNAVAILABLE.withDescription("restarting"));
        s1.writeFailures.add(Status.DEADLINE_EXCEEDED);

        int code = run(Map.of("S1", s1.target()), "stock-out", "P-01", "4");

        assertEquals(InventoryCli.OK, code, err());
        assertEquals(3, s1.commands.size());
        assertEquals(1, s1.commands.stream().map(CommandRequest::getRequestId).distinct().count());
        assertEquals(OperationType.STOCK_OUT, s1.commands.get(2).getOperation());
        assertEquals(4, s1.commands.get(2).getQuantity());
        assertEquals(List.of(Duration.ofMillis(500), Duration.ofMillis(1000)), sleeps);
        assertTrue(err().contains("attempt 1 failed: UNAVAILABLE restarting"), err());
    }

    @Test void givesUpAfterMaxAttemptsAndPrintsTheRequestIdToReuse() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 0, "READY");
        for (int i = 0; i < InventoryCli.MAX_ATTEMPTS; i++) {
            s1.writeFailures.add(Status.UNAVAILABLE);
        }
        String requestId = "3f2c1a8e-0d4b-4c3e-9a51-2b7d6e8f9a10";

        int code = run(Map.of("S1", s1.target()), "stock-in", "P-01", "5", "--request-id", requestId);

        assertEquals(InventoryCli.FAILED, code);
        assertEquals(InventoryCli.MAX_ATTEMPTS, s1.commands.size());
        assertTrue(s1.commands.stream().allMatch(c -> requestId.equals(c.getRequestId())));
        assertTrue(err().contains("retry later with --request-id " + requestId), err());
    }

    @Test void rejectedCommandIsNotRetried() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 3, "READY");
        s1.writeFailures.add(Status.FAILED_PRECONDITION.withDescription("Not enough stock for P-01"));

        int code = run(Map.of("S1", s1.target()), "stock-out", "P-01", "99");

        assertEquals(InventoryCli.FAILED, code);
        assertEquals(1, s1.commands.size());
        assertTrue(sleeps.isEmpty());
        assertTrue(err().contains("FAILED_PRECONDITION Not enough stock for P-01"), err());
    }

    /** T24: two PRIMARY nodes in the same epoch: clear error and no write is sent. */
    @Test void twoPrimariesInSameEpochBlockTheWrite() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 5, 12, "READY");
        FakeNode s2 = start("S2", "PRIMARY", 5, 11, "READY");

        int code = run(Map.of("S1", s1.target(), "S2", s2.target()), "stock-in", "P-01", "1");

        assertEquals(InventoryCli.FAILED, code);
        assertTrue(s1.commands.isEmpty());
        assertTrue(s2.commands.isEmpty());
        assertTrue(err().contains("several nodes are PRIMARY in epoch 5"), err());
        assertTrue(err().contains("nothing was sent"), err());
    }

    @Test void noPrimarySuggestsPromote() throws Exception {
        FakeNode s2 = start("S2", "REPLICA", 1, 4, "READY");

        int code = run(Map.of("S1", DOWN, "S2", s2.target()), "create", "P-01", "Pen", "box");

        assertEquals(InventoryCli.FAILED, code);
        assertTrue(s2.commands.isEmpty());
        assertTrue(err().contains("run: promote"), err());
    }

    /** T22: --node sends the write to that node whatever its role; the replica's refusal is shown, not retried. */
    @Test void nodeOptionSendsTheWriteToThatNodeWithoutLookingForThePrimary() throws Exception {
        FakeNode s1 = start("S1", "REPLICA", 1, 7, "READY");
        FakeNode s2 = start("S2", "PRIMARY", 2, 8, "READY");
        s1.writeFailures.add(Status.FAILED_PRECONDITION.withDescription("Node S1 is not the primary"));
        Map<String, String> nodes = Map.of("S1", s1.target(), "S2", s2.target());

        assertEquals(InventoryCli.FAILED, run(nodes, "stock-in", "P-01", "2", "--node", "s1"));
        assertEquals(1, s1.commands.size());
        assertEquals(OperationType.STOCK_IN, s1.commands.get(0).getOperation());
        assertTrue(s2.commands.isEmpty());
        assertTrue(sleeps.isEmpty());
        assertTrue(err().contains("FAILED_PRECONDITION Node S1 is not the primary"), err());

        assertEquals(InventoryCli.OK, run(Map.of("S1", DOWN), "create", "P-02", "Ink", "bottle", "--node", s2.target()),
                err());
        assertEquals(OperationType.CREATE_PRODUCT, s2.commands.get(0).getOperation());
        assertTrue(out().contains("committed: node=" + s2.target() + " epoch=2"), out());
    }

    @Test void policyChangesGoToThePrimary() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 0, "READY");
        FakeNode s2 = start("S2", "REPLICA", 1, 0, "READY");
        Map<String, String> nodes = Map.of("S1", s1.target(), "S2", s2.target());

        assertEquals(InventoryCli.OK, run(nodes, "set-delay", "10"), err());
        assertEquals(InventoryCli.OK, run(nodes, "set-batch", "4"), err());

        assertEquals(2, s1.policyUpdates.size());
        assertEquals(PolicyType.DELAY_SECONDS, s1.policyUpdates.get(0).getPolicyType());
        assertEquals(10, s1.policyUpdates.get(0).getNewValue());
        assertEquals(PolicyType.BATCH_SIZE, s1.policyUpdates.get(1).getPolicyType());
        assertEquals(4, s1.policyUpdates.get(1).getNewValue());
        assertTrue(s2.policyUpdates.isEmpty());
        assertTrue(out().contains("accepted: BATCH_SIZE=4 configuration_version=2"), out());
        // T20: UpdatePolicy needs the cluster token (docs/thiet-ke.md, section 5).
        assertEquals(2, s1.authorizations.stream()
                .filter(("UpdatePolicy -> Bearer " + TOKEN)::equals).count(),
                s1.authorizations.toString());
    }

    @Test void inventoryQueriesOneNodeOrEveryNode() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 9, "READY");
        FakeNode s3 = start("S3", "REPLICA", 1, 4, "READY");
        Map<String, String> nodes = Map.of("S1", s1.target(), "S3", s3.target(), "S4", DOWN);

        assertEquals(InventoryCli.OK, run(nodes, "inventory", "P-01", "--node", "s3"), err());
        assertTrue(s1.inventoryQueries.isEmpty());
        assertEquals(List.of("P-01"), s3.inventoryQueries);
        assertTrue(out().contains("node=S3 epoch=1 applied=4 product=P-01 quantity=7 unit=box name=Pen"), out());

        assertEquals(InventoryCli.FAILED, run(nodes, "inventory"));
        assertEquals(List.of("*"), s1.inventoryQueries);
        assertTrue(out().contains("node=S1 epoch=1 applied=9 products=2"), out());
        assertTrue(out().contains("  P-02 quantity=0 unit=bottle name=Ink"), out());
        assertTrue(out().contains(DOWN + " -> UNAVAILABLE"), out());
    }

    @Test void promoteIsRefusedWhilePrimaryAnswers() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 10, "READY");
        FakeNode s2 = start("S2", "REPLICA", 1, 7, "READY");

        int code = run(Map.of("S1", s1.target(), "S2", s2.target()), "promote");

        assertEquals(InventoryCli.FAILED, code);
        assertTrue(s2.promotes.isEmpty());
        assertTrue(err().contains("promote refused: a serving primary answers GetStatus"), err());
        // The status printed before the plan measures the lag against the primary that answers.
        assertTrue(out().contains("node=S2 role=REPLICA epoch=1 issued=0 applied=7 lag=3"), out());
    }

    @Test void promoteSendsTheCandidateEpochAndReports() throws Exception {
        FakeNode s2 = start("S2", "REPLICA", 1, 104, "READY");
        FakeNode s3 = start("S3", "REPLICA", 1, 104, "READY");
        FakeNode s4 = start("S4", "REPLICA", 1, 102, "READY");

        int code = run(Map.of("S1", DOWN, "S2", s2.target(), "S3", s3.target(), "S4", s4.target()), "promote");

        assertEquals(InventoryCli.OK, code, err());
        assertEquals(1, s2.promotes.size());
        assertEquals(1, s2.promotes.get(0).getExpectedEpoch());
        assertTrue(s3.promotes.isEmpty());
        assertTrue(out().contains("candidate: S2 " + s2.target()), out());
        assertTrue(out().contains("tie broken by order S2, S3, S4"), out());
        assertTrue(out().contains("promoted: node=S2 new_epoch=2 start_seq=105 s4_source=S2"), out());
        assertTrue(out().contains("node=S2 role=PRIMARY epoch=2 issued=105 applied=105 lag=0"), out());
        assertTrue(out().contains("node=S4 role=REPLICA epoch=1 issued=0 applied=102 lag=3"), out());
        // T20: promote needs the cluster token (docs/thiet-ke.md, section 5).
        assertTrue(s2.authorizations.contains("Promote -> Bearer " + TOKEN),
                s2.authorizations.toString());
    }

    /** T20: CLUSTER_TOKEN, or the local default when it is unset or blank. */
    @Test void clusterTokenComesFromTheEnvironment() {
        assertEquals("s3cret", InventoryCli.clusterToken(Map.of("CLUSTER_TOKEN", "s3cret")));
        assertEquals(InventoryCli.LOCAL_CLUSTER_TOKEN, InventoryCli.clusterToken(Map.of()));
        assertEquals(InventoryCli.LOCAL_CLUSTER_TOKEN, InventoryCli.clusterToken(Map.of("CLUSTER_TOKEN", " ")));
    }

    /** A non-ASCII CLUSTER_TOKEN fails only the calls, with a clear message; help still works. */
    @Test void nonAsciiTokenFailsTheCallNotTheCli() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 1, 10, "READY");
        Map<String, String> nodes = Map.of("S1", s1.target());

        token = "mật-khẩu";

        assertEquals(InventoryCli.OK, run(nodes, "help"));
        assertEquals(InventoryCli.FAILED, run(nodes, "set-delay", "5"));
        assertTrue(err().contains("CLUSTER_TOKEN must contain printable ASCII characters only"), err());
        assertTrue(s1.policyUpdates.isEmpty());
    }

    @Test void statusWarnsAboutTwoPrimariesInSameEpoch() throws Exception {
        FakeNode s1 = start("S1", "PRIMARY", 5, 12, "READY");
        FakeNode s2 = start("S2", "PRIMARY", 5, 11, "READY");

        assertEquals(InventoryCli.OK, run(Map.of(), "status", s1.target(), s2.target()));
        assertTrue(out().contains("WARNING: several nodes are PRIMARY in epoch 5"), out());
    }

    private FakeNode start(String id, String role, long epoch, long applied, String status) throws IOException {
        FakeNode node = new FakeNode(id, role, epoch, applied, status);
        started.add(node);
        return node;
    }

    private int run(Map<String, String> nodes, String... args) throws InterruptedException {
        Map<String, String> ordered = new LinkedHashMap<>();
        for (String id : NodeAddresses.NODE_IDS) {
            if (nodes.containsKey(id)) {
                ordered.put(id, nodes.get(id));
            }
        }
        InventoryCli cli = new InventoryCli(ordered, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8), sleeps::add, token);
        return cli.run(args);
    }

    private String out() {
        return out.toString(StandardCharsets.UTF_8);
    }

    private String err() {
        return err.toString(StandardCharsets.UTF_8);
    }
}
