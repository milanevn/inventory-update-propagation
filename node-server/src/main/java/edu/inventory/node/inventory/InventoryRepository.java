package edu.inventory.node.inventory;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * JDBC access of the inventory package to its business tables. They are written only by {@code EventApplier};
 * this class reads them. Request deduplication is {@code core.ProcessedRequestRepository}.
 *
 * <p>Reads join {@code node_state} (read-only) in the same statement, so the stock and the reported position
 * ({@code epoch}, {@code last_applied_seq}) come from one snapshot (FR-07); two statements under READ COMMITTED
 * could report a position that does not match the stock. Write-path methods join the caller's transaction
 * ({@link Propagation#MANDATORY}), which holds the {@code node_state} lock.
 */
@Repository
public class InventoryRepository {

    private static final String COLUMNS = """
            SELECT ns.epoch, ns.last_applied_seq, ns.status, p.product_code, p.product_name, p.unit, i.quantity
              FROM node_state ns""";

    private final JdbcTemplate jdbc;

    public InventoryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public InventoryRead findInventory(String productCode) {
        List<Row> rows = jdbc.query(COLUMNS + """
                  LEFT JOIN products p ON p.product_code = ?
                  LEFT JOIN inventory i ON i.product_code = p.product_code
                 WHERE ns.singleton = TRUE""", InventoryRepository::row, productCode);
        Row row = rows.get(0);
        return new InventoryRead(row.position(), Optional.ofNullable(row.item()));
    }

    /**
     * Ordered with the "C" collation so every node lists products in the same order whatever the locale of
     * its database.
     */
    public InventoryList listInventory() {
        List<Row> rows = jdbc.query(COLUMNS + """
                  LEFT JOIN (products p JOIN inventory i ON i.product_code = p.product_code) ON TRUE
                 WHERE ns.singleton = TRUE
                 ORDER BY p.product_code COLLATE "C\"""", InventoryRepository::row);
        List<StockItem> items = new ArrayList<>();
        for (Row row : rows) {
            if (row.item() != null) items.add(row.item());
        }
        return new InventoryList(rows.get(0).position(), List.copyOf(items));
    }

    /** Current stock under the caller's lock; empty if the product does not exist. */
    @Transactional(propagation = Propagation.MANDATORY)
    public OptionalLong findQuantity(String productCode) {
        List<Long> quantity = jdbc.queryForList("SELECT quantity FROM inventory WHERE product_code = ?", Long.class,
                productCode);
        return quantity.isEmpty() ? OptionalLong.empty() : OptionalLong.of(quantity.get(0));
    }

    private record Row(NodePosition position, StockItem item) {
    }

    private static Row row(ResultSet rs, int rowNum) throws SQLException {
        NodePosition position = new NodePosition(rs.getLong("epoch"), rs.getLong("last_applied_seq"),
                rs.getString("status"));
        String code = rs.getString("product_code");
        StockItem item = code == null ? null
                : new StockItem(code, rs.getString("product_name"), rs.getString("unit"), rs.getLong("quantity"));
        return new Row(position, item);
    }
}
