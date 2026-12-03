package edu.inventory.node.inventory;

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JDBC access of the inventory package against PostgreSQL: reads carry the node position from the same
 * statement (FR-07) and write-path lookups run in the caller's transaction. Groundwork for T01.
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

    private void product(String code, String name, String unit, long quantity) {
        jdbc.update("INSERT INTO products (product_code, product_name, unit) VALUES (?, ?, ?)", code, name, unit);
        jdbc.update("INSERT INTO inventory (product_code, quantity) VALUES (?, ?)", code, quantity);
    }
}
