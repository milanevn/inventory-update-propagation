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
import java.util.UUID;

/**
 * JDBC access of the inventory package. Business rows are written only by {@code EventApplier}; this class
 * reads them, and stores the result of commands rejected after checking the data.
 *
 * <p>Reads join {@code node_state} in the same statement, so the stock and the reported position
 * ({@code epoch}, {@code last_applied_seq}) come from one snapshot (FR-07). Write-path methods join the
 * caller's transaction ({@link Propagation#MANDATORY}), which holds the {@code node_state} lock.
 */
@Repository
public class InventoryRepository {

    /** Where this node is in the history, read with the data it reports. */
    public record NodePosition(long epoch, long lastAppliedSeq, String status) {
    }

    public record StockItem(String productCode, String productName, String unit, long quantity) {
    }

    public record InventoryRead(NodePosition position, Optional<StockItem> item) {
    }

    /** @param items ascending {@code product_code} */
    public record InventoryList(NodePosition position, List<StockItem> items) {
    }

    /**
     * @param sameRequest the stored {@code request_payload} equals the new one (compared as {@code jsonb})
     */
    public record StoredRequest(boolean sameRequest, String responsePayload) {
    }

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

    /** The stored result of an earlier request with this id, if any (docs/thiet-ke.md section 4, step 3). */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<StoredRequest> findProcessedRequest(UUID requestId, String requestPayload) {
        return jdbc.query("""
                        SELECT request_payload = CAST(? AS jsonb) AS same_request, response_payload::text AS response
                          FROM processed_requests WHERE request_id = ?""",
                (rs, rowNum) -> new StoredRequest(rs.getBoolean("same_request"), rs.getString("response")),
                requestPayload, requestId).stream().findFirst();
    }

    /** Stores the result of a command rejected after checking the data; no event, so {@code event_id} is NULL. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void insertRejected(UUID requestId, String requestPayload, String responsePayload) {
        jdbc.update("""
                INSERT INTO processed_requests (request_id, event_id, request_payload, response_payload)
                VALUES (?, NULL, CAST(? AS jsonb), CAST(? AS jsonb))""", requestId, requestPayload, responsePayload);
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
