package edu.inventory.node.inventory;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.node.support.AbstractNodeIT;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ExecuteCommand over gRPC (design sections 4 and 5).
 *
 * <p>T01: create, stock-in and stock-out on the primary; every error code; a command rejected or not accepted
 * leaves no event. T02 (primary side only): the peers of a test node are unreachable, yet the client still
 * gets its result and the event stays in {@code operation_log}; no destination cursor moves. The replica
 * catching up is end-to-end work of TV3/TV2.
 */
class ExecuteCommandIT extends AbstractNodeIT {

    @Autowired JdbcTemplate jdbc;

    private ManagedChannel channel;
    private InventoryServiceGrpc.InventoryServiceBlockingStub stub;

    @BeforeEach void connect() {
        resetNode();
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        stub = InventoryServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach void disconnect() throws InterruptedException {
        channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        resetNode();
    }

    /** T01, T02 (primary side). */
    @Test void primaryCommitsCommandsWithoutWaitingForReplicas() {
        long cursorsBefore = jdbc.queryForObject("SELECT count(*) FROM replication_progress", Long.class);

        CommandReply create = execute(create("P-01"));
        CommandReply in = execute(stock(OperationType.STOCK_IN, "P-01", 10));
        CommandReply out = execute(stock(OperationType.STOCK_OUT, "P-01", 4));

        assertTrue(create.getCommitted() && in.getCommitted() && out.getCommitted());
        assertEquals(List.of(1L, 2L, 3L), List.of(create.getSeq(), in.getSeq(), out.getSeq()));
        assertEquals(1, out.getEpoch());
        assertEquals("", create.getVoucherNo());
        assertEquals("IN-1-2", in.getVoucherNo());
        assertEquals("OUT-1-3", out.getVoucherNo());
        assertEquals(UUID.fromString(out.getEventId()), jdbc.queryForObject(
                "SELECT event_id FROM operation_log WHERE seq = 3", UUID.class));
        assertEquals(6, call().getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build()).getQuantity());
        assertEquals(cursorsBefore, jdbc.queryForObject("SELECT count(*) FROM replication_progress", Long.class));
        assertEquals(0L, jdbc.queryForObject("SELECT coalesce(sum(last_acked_seq), 0) FROM replication_progress", Long.class));
    }

    /** T01: business rejections are stored and answered again on retry; none of them is an event. */
    @Test void rejectionsMapToTheirCodesAndRepeatOnRetry() {
        execute(create("P-01"));
        execute(stock(OperationType.STOCK_IN, "P-01", 5));

        CommandRequest tooMuch = stock(OperationType.STOCK_OUT, "P-01", 6);
        assertCode(Status.Code.ALREADY_EXISTS, create("P-01"));
        assertCode(Status.Code.NOT_FOUND, stock(OperationType.STOCK_IN, "P-404", 1));
        assertCode(Status.Code.NOT_FOUND, stock(OperationType.STOCK_OUT, "P-404", 1));
        StatusRuntimeException first = assertCode(Status.Code.FAILED_PRECONDITION, tooMuch);
        StatusRuntimeException retried = assertCode(Status.Code.FAILED_PRECONDITION, tooMuch);

        assertEquals(first.getStatus().getDescription(), retried.getStatus().getDescription());
        assertEquals(2L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals(5L, jdbc.queryForObject("SELECT quantity FROM inventory WHERE product_code = 'P-01'", Long.class));
    }

    @Test void retryWithTheSameRequestReturnsTheSameReply() {
        CommandRequest create = create("P-01");

        CommandReply first = execute(create);

        assertEquals(first, execute(create));
        assertCode(Status.Code.INVALID_ARGUMENT, create.toBuilder().setProductName("Other").build());
        assertEquals(1L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
    }

    /** Malformed requests are rejected before the lock and leave no row. */
    @Test void malformedRequestsAreInvalidArgument() {
        assertCode(Status.Code.INVALID_ARGUMENT, create("P-01").toBuilder().setRequestId("not-a-uuid").build());
        assertCode(Status.Code.INVALID_ARGUMENT, create("P-01").toBuilder().setOperation(OperationType.POLICY_CHANGE).build());
        assertCode(Status.Code.INVALID_ARGUMENT, create("P-01").toBuilder().setOperation(OperationType.OPERATION_UNSPECIFIED).build());
        assertCode(Status.Code.INVALID_ARGUMENT, create("P-01").toBuilder().setQuantity(3).build());
        assertCode(Status.Code.INVALID_ARGUMENT, stock(OperationType.STOCK_IN, "P-01", 0));
        assertCode(Status.Code.INVALID_ARGUMENT, create("P".repeat(65)));

        assertNothingWritten();
    }

    @Test void replicaOrUnavailableNodeRefusesWrites() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA' WHERE singleton = TRUE");
        assertCode(Status.Code.FAILED_PRECONDITION, create("P-01"));

        jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'RESTORING' WHERE singleton = TRUE");
        assertCode(Status.Code.UNAVAILABLE, create("P-01"));

        jdbc.update("UPDATE node_state SET role = 'REPLICA', status = 'QUARANTINED' WHERE singleton = TRUE");
        assertCode(Status.Code.UNAVAILABLE, create("P-01"));

        assertNothingWritten();
    }

    private CommandReply execute(CommandRequest request) {
        return call().executeCommand(request);
    }

    private StatusRuntimeException assertCode(Status.Code expected, CommandRequest request) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, () -> execute(request));
        assertEquals(expected, error.getStatus().getCode(), error::toString);
        return error;
    }

    private InventoryServiceGrpc.InventoryServiceBlockingStub call() {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private static CommandRequest create(String code) {
        return CommandRequest.newBuilder().setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT).setProductCode(code)
                .setProductName("Laptop").setUnit("pcs").build();
    }

    private static CommandRequest stock(OperationType operation, String code, long quantity) {
        return CommandRequest.newBuilder().setRequestId(UUID.randomUUID().toString())
                .setOperation(operation).setProductCode(code).setQuantity(quantity).build();
    }

    private void assertNothingWritten() {
        for (String table : List.of("products", "operation_log", "processed_requests")) {
            assertEquals(0L, jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class), table);
        }
    }

    private void resetNode() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory", "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }
}
