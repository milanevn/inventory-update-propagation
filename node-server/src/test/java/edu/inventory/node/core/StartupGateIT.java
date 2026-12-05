package edu.inventory.node.core;

import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.FetchRequest;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.support.AbstractNodeIT;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T25 (part of M2): until the startup check has finished, the node takes neither writes nor events and
 * answers {@code UNAVAILABLE}, leaving no row behind; {@code GetStatus} still answers
 * (docs/thiet-ke.md, section 6 "Khởi động an toàn").
 *
 * <p>The {@code @TestBean} gate is created once per cached Spring context and {@link StartupGate#open()}
 * cannot be undone, so every assertion that needs a closed gate must come before {@code open()} in the
 * same test method.
 */
class StartupGateIT extends AbstractNodeIT {

    /** A gate that starts closed, as on a node whose startup check is still running. */
    @TestBean(methodName = "closedGate")
    StartupGate gate;

    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;

    private ManagedChannel channel;

    static StartupGate closedGate() {
        return new StartupGate(new StartupCheckProperties(true));
    }

    @BeforeEach void connect() {
        resetNode("PRIMARY");
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
    }

    @AfterEach void disconnect() throws InterruptedException {
        channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        resetNode("PRIMARY");
    }

    /** T25: closed gate rejects ExecuteCommand, ApplyEvents, FetchEvents and Promote with UNAVAILABLE; opening it lets writes in. */
    @Test void closedGateRejectsWritesAndEventsButStillAnswersGetStatus() {
        assertUnavailable(() -> inventory().executeCommand(createProduct("P-01")));

        resetNode("REPLICA");
        EventBatch batch = EventBatch.newBuilder()
                .setSourceNodeId("S2")
                .setEpoch(1)
                .addEvents(codec.toReplicationEvent(codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                        new ProductCreated("P-01", "Keyboard", "pcs"))))
                .build();
        assertUnavailable(() -> ReplicationServiceGrpc.newBlockingStub(channel).applyEvents(batch));
        assertUnavailable(() -> ReplicationServiceGrpc.newBlockingStub(channel).fetchEvents(FetchRequest.newBuilder()
                .setRequestingNodeId("S2")
                .setEpoch(1)
                .setAfterSeq(0)
                .setLimit(10)
                .build()));
        assertUnavailable(() -> NodeServiceGrpc.newBlockingStub(channel)
                .promote(PromoteRequest.newBuilder().setExpectedEpoch(1).build()));

        assertEquals(0L, count("operation_log"));
        assertEquals(0L, count("processed_requests"));
        assertEquals(0L, count("products"));
        assertEquals(0L, NodeServiceGrpc.newBlockingStub(channel)
                .getStatus(NodeStatusRequest.getDefaultInstance()).getLastAppliedSeq());

        resetNode("PRIMARY");
        gate.open();
        assertTrue(inventory().executeCommand(createProduct("P-01")).getCommitted());
        assertEquals(1L, count("operation_log"));
    }

    private void assertUnavailable(Executable call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call);
        assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode());
        assertTrue(error.getStatus().getDescription().contains("startup check"), error.getStatus().getDescription());
    }

    private InventoryServiceGrpc.InventoryServiceBlockingStub inventory() {
        return InventoryServiceGrpc.newBlockingStub(channel);
    }

    private static CommandRequest createProduct(String code) {
        return CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode(code)
                .setProductName("Keyboard")
                .setUnit("pcs")
                .build();
    }

    private long count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class);
    }

    private void resetNode(String role) {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory",
                "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = ?, epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE", role);
    }
}
