package edu.inventory.node.inventory;

import edu.inventory.node.inventory.InventoryRepository.InventoryList;
import edu.inventory.node.inventory.InventoryRepository.InventoryRead;
import edu.inventory.node.inventory.InventoryRepository.NodePosition;
import edu.inventory.node.inventory.InventoryRepository.StockItem;
import edu.inventory.node.inventory.InventoryRepository.StoredRequest;
import edu.inventory.node.support.AbstractNodeIT;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JDBC access of the inventory package against PostgreSQL: reads carry the node position from the same
 * statement (FR-07), write-path lookups run in the caller's transaction, rejected commands are stored
 * without an event. Groundwork for T01.
 */
class InventoryRepositoryIT extends AbstractNodeIT {

    @Autowired JdbcTemplate jdbc;
    @Autowired InventoryRepository repository;
    @Autowired PlatformTransactionManager transactionManager;

    private TransactionTemplate tx;

    @BeforeEach @AfterEach void resetNode() {
        tx = new TransactionTemplate(transactionManager);
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory",
                "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    @Test void inventoryReadCarriesTheNodePosition() {
        product("P-01", "Laptop", "pcs", 6);
        jdbc.update("UPDATE node_state SET role = 'REPLICA', epoch = 3, last_applied_seq = 7 WHERE singleton = TRUE");

        InventoryRead found = repository.findInventory("P-01");
        InventoryRead missing = repository.findInventory("P-404");

        assertEquals(new NodePosition(3, 7, "READY"), found.position());
        assertEquals(Optional.of(new StockItem("P-01", "Laptop", "pcs", 6)), found.item());
        assertEquals(new NodePosition(3, 7, "READY"), missing.position());
        assertEquals(Optional.empty(), missing.item());
    }

    @Test void listIsOrderedByProductCodeAndCarriesThePosition() {
        assertEquals(new InventoryList(new NodePosition(1, 0, "READY"), List.of()), repository.listInventory());

        product("P-02", "Mouse", "pcs", 0);
        product("P-01", "Laptop", "pcs", 6);
        jdbc.update("UPDATE node_state SET status = 'RESTORING', last_applied_seq = 4 WHERE singleton = TRUE");

        assertEquals(new InventoryList(new NodePosition(1, 4, "RESTORING"), List.of(
                        new StockItem("P-01", "Laptop", "pcs", 6), new StockItem("P-02", "Mouse", "pcs", 0))),
                repository.listInventory());
    }

    @Test void quantityIsReadInTheCallersTransaction() {
        product("P-01", "Laptop", "pcs", 6);

        assertEquals(OptionalLong.of(6), tx.execute(status -> repository.findQuantity("P-01")));
        assertEquals(OptionalLong.empty(), tx.execute(status -> repository.findQuantity("P-404")));
        assertThrows(IllegalTransactionStateException.class, () -> repository.findQuantity("P-01"));
    }

    @Test void rejectedCommandIsStoredWithoutEventAndFoundByJsonbComparison() {
        UUID requestId = UUID.randomUUID();
        String request = "{\"operation\":\"STOCK_OUT\",\"productCode\":\"P-01\",\"quantity\":9}";
        String response = "{\"committed\":false,\"code\":\"FAILED_PRECONDITION\",\"message\":\"Not enough stock\"}";

        tx.executeWithoutResult(status -> repository.insertRejected(requestId, request, response));

        assertNull(jdbc.queryForObject("SELECT event_id FROM processed_requests WHERE request_id = ?", UUID.class,
                requestId));
        Optional<StoredRequest> sameReordered = tx.execute(status -> repository.findProcessedRequest(requestId,
                "{\"quantity\":9,\"productCode\":\"P-01\",\"operation\":\"STOCK_OUT\"}"));
        assertTrue(sameReordered.orElseThrow().sameRequest());
        assertTrue(jdbc.queryForObject("SELECT CAST(? AS jsonb) = CAST(? AS jsonb)", Boolean.class,
                sameReordered.orElseThrow().responsePayload(), response));
        assertFalse(tx.execute(status -> repository.findProcessedRequest(requestId,
                "{\"operation\":\"STOCK_OUT\",\"productCode\":\"P-01\",\"quantity\":8}")).orElseThrow().sameRequest());
        assertEquals(Optional.empty(), tx.execute(status -> repository.findProcessedRequest(UUID.randomUUID(), request)));
        assertThrows(IllegalTransactionStateException.class,
                () -> repository.insertRejected(UUID.randomUUID(), request, response));
    }

    private void product(String code, String name, String unit, long quantity) {
        jdbc.update("INSERT INTO products (product_code, product_name, unit) VALUES (?, ?, ?)", code, name, unit);
        jdbc.update("INSERT INTO inventory (product_code, quantity) VALUES (?, ?)", code, quantity);
    }
}
