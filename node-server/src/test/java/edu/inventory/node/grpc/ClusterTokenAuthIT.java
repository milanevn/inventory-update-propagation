package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.FetchRequest;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyType;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.TestChannels;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * T20: internal RPCs without the shared token, or with a wrong one, are refused with UNAUTHENTICATED and
 * change nothing; GetStatus and InventoryService need no token (docs/thiet-ke.md, section 5).
 */
class ClusterTokenAuthIT extends AbstractNodeIT {

    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;

    @BeforeEach @AfterEach void resetReplica() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory",
                "products", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE replication_policy SET delay_seconds = 5, batch_size = 3, config_version = 1");
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    /** T20 */
    @Test void internalRpcsWithoutOrWithWrongTokenAreUnauthenticatedAndChangeNothing() throws Exception {
        Map<String, Object> before = snapshot();
        for (ManagedChannel channel : List.of(TestChannels.withoutToken(grpcPort()),
                TestChannels.withToken(grpcPort(), "wrong-token"))) {
            try {
                ReplicationServiceGrpc.ReplicationServiceBlockingStub replication =
                        ReplicationServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
                NodeServiceGrpc.NodeServiceBlockingStub node =
                        NodeServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
                assertUnauthenticated(() -> replication.applyEvents(batch()));
                assertUnauthenticated(() -> replication.fetchEvents(FetchRequest.newBuilder()
                        .setRequestingNodeId("S2").setEpoch(1).setAfterSeq(0).setLimit(10).build()));
                assertUnauthenticated(() -> node.updatePolicy(PolicyUpdateRequest.newBuilder()
                        .setPolicyType(PolicyType.DELAY_SECONDS).setNewValue(30)
                        .setAdminRequestId(UUID.randomUUID().toString()).build()));
                assertUnauthenticated(() -> node.promote(PromoteRequest.newBuilder().setExpectedEpoch(1).build()));

                // Calls without a token still work where none is needed.
                assertEquals("S1", node.getStatus(NodeStatusRequest.getDefaultInstance()).getNodeId());
                assertEquals(0, InventoryServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                        .listInventory(ListInventoryRequest.getDefaultInstance()).getItemsCount());
            } finally {
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
        assertEquals(before, snapshot());
    }

    /** T20: the same batch with the right token is applied, so the refusals above came from the token only. */
    @Test void theSameBatchWithTheRightTokenIsApplied() throws Exception {
        ManagedChannel channel = TestChannels.local(grpcPort());
        try {
            assertEquals(ApplyCode.APPLIED, ReplicationServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS).applyEvents(batch()).getResult());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
        assertEquals(2L, jdbc.queryForObject("SELECT last_applied_seq FROM node_state", Long.class));
        assertEquals(4L, jdbc.queryForObject("SELECT quantity FROM inventory WHERE product_code = 'T20-P'",
                Long.class));
    }

    private EventBatch batch() {
        return EventBatch.newBuilder().setSourceNodeId("S2").setDestinationNodeId("S1").setEpoch(1)
                .addEvents(codec.toReplicationEvent(codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                        new ProductCreated("T20-P", "Token test", "pcs"))))
                .addEvents(codec.toReplicationEvent(codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                        new StockIn("T20-P", 4, "IN-1-2"))))
                .build();
    }

    private Map<String, Object> snapshot() {
        return jdbc.queryForMap("SELECT n.role, n.epoch, n.last_issued_seq, n.last_applied_seq, n.status, "
                + "p.delay_seconds, p.batch_size, p.config_version, "
                + "(SELECT count(*) FROM operation_log) AS events, (SELECT count(*) FROM products) AS products, "
                + "(SELECT count(*) FROM epoch_history) AS epochs, "
                + "(SELECT count(*) FROM processed_requests) AS requests "
                + "FROM node_state n CROSS JOIN replication_policy p");
    }

    private static void assertUnauthenticated(Executable call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call);
        assertEquals(Status.Code.UNAUTHENTICATED, error.getStatus().getCode(), error.getStatus().toString());
    }
}
