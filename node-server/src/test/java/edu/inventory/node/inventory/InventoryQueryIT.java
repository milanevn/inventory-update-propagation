package edu.inventory.node.inventory;

import edu.inventory.contracts.v1.InventoryItem;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.ListInventoryRequest;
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

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * GetInventory and ListInventory over gRPC (FR-07, design section 5): every READY node answers with its
 * node_id, epoch and last_applied_seq; QUARANTINED and RESTORING nodes answer UNAVAILABLE.
 */
class InventoryQueryIT extends AbstractNodeIT {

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

    @Test void getInventoryReturnsStockWithTheNodePosition() {
        product("P-01", "Laptop", "pcs", 6);
        jdbc.update("UPDATE node_state SET last_issued_seq = 3, last_applied_seq = 3 WHERE singleton = TRUE");

        InventoryReply reply = call().getInventory(query("P-01"));

        assertEquals(InventoryReply.newBuilder().setProductCode("P-01").setProductName("Laptop").setUnit("pcs")
                .setQuantity(6).setNodeId("S1").setEpoch(1).setLastAppliedSeq(3).build(), reply);
    }

    @Test void missingProductIsNotFoundAndEmptyCodeIsInvalid() {
        assertCode(Status.Code.NOT_FOUND, () -> call().getInventory(query("P-404")));
        assertCode(Status.Code.INVALID_ARGUMENT, () -> call().getInventory(query("")));
        assertCode(Status.Code.INVALID_ARGUMENT, () -> call().getInventory(query("P\u0000")));
    }

    @Test void listIsOrderedByProductCodeWithTheNodePosition() {
        assertEquals(ListInventoryReply.newBuilder().setNodeId("S1").setEpoch(1).build(), list());

        product("P-02", "Mouse", "pcs", 0);
        product("P-01", "Laptop", "pcs", 6);

        ListInventoryReply reply = list();
        assertEquals(List.of(
                InventoryItem.newBuilder().setProductCode("P-01").setProductName("Laptop").setUnit("pcs").setQuantity(6).build(),
                InventoryItem.newBuilder().setProductCode("P-02").setProductName("Mouse").setUnit("pcs").setQuantity(0).build()),
                reply.getItemsList());
        assertEquals("S1", reply.getNodeId());
    }

    @Test void replicaServesReads() {
        product("P-01", "Laptop", "pcs", 6);
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 2, last_applied_seq = 9 WHERE singleton = TRUE");

        InventoryReply reply = call().getInventory(query("P-01"));

        assertEquals(6, reply.getQuantity());
        assertEquals(2, reply.getEpoch());
        assertEquals(9, reply.getLastAppliedSeq());
    }

    @Test void quarantinedOrRestoringNodeDoesNotServeReads() {
        product("P-01", "Laptop", "pcs", 6);
        for (String status : List.of("QUARANTINED", "RESTORING")) {
            jdbc.update("UPDATE node_state SET status = ? WHERE singleton = TRUE", status);

            assertCode(Status.Code.UNAVAILABLE, () -> call().getInventory(query("P-01")));
            assertCode(Status.Code.UNAVAILABLE, () -> call().getInventory(query("P-404")));
            assertCode(Status.Code.UNAVAILABLE, this::list);
        }
    }

    private InventoryServiceGrpc.InventoryServiceBlockingStub call() {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private ListInventoryReply list() {
        return call().listInventory(ListInventoryRequest.getDefaultInstance());
    }

    private static InventoryQuery query(String productCode) {
        return InventoryQuery.newBuilder().setProductCode(productCode).build();
    }

    private static void assertCode(Status.Code expected, Executable call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call);
        assertEquals(expected, error.getStatus().getCode(), error::toString);
    }

    private void product(String code, String name, String unit, long quantity) {
        jdbc.update("INSERT INTO products (product_code, product_name, unit) VALUES (?, ?, ?)", code, name, unit);
        jdbc.update("INSERT INTO inventory (product_code, quantity) VALUES (?, ?)", code, quantity);
    }

    private void resetNode() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory", "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }
}
