package edu.inventory.node.recovery;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Single-statement invariant query checking {@code inventory.quantity == SUM(stock_in) - SUM(stock_out)}
 * and non-negativity across all products (docs/thiet-ke.md, section 6 "Phục hồi dữ liệu").
 */
@Repository
public class InvariantRepository {

    private final JdbcTemplate jdbc;

    public InvariantRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Checks every product in one SQL snapshot. Call inside a {@code REPEATABLE READ} read-only
     * transaction so concurrent event commits never split stock-in/out rows from {@code inventory}.
     */
    @Transactional(propagation = Propagation.MANDATORY, readOnly = true)
    public List<InvariantViolation> findViolations() {
        return jdbc.query("""
                SELECT p.product_code,
                       i.quantity AS actual_quantity,
                       COALESCE(si.total_in, 0) AS total_in,
                       COALESCE(so.total_out, 0) AS total_out
                  FROM products p
                  LEFT JOIN inventory i ON i.product_code = p.product_code
                  LEFT JOIN (
                      SELECT product_code, SUM(quantity)::numeric AS total_in
                        FROM stock_in
                       GROUP BY product_code
                  ) si ON si.product_code = p.product_code
                  LEFT JOIN (
                      SELECT product_code, SUM(quantity)::numeric AS total_out
                        FROM stock_out
                       GROUP BY product_code
                  ) so ON so.product_code = p.product_code
                 WHERE i.quantity IS NULL
                    OR i.quantity < 0
                    OR i.quantity::numeric <> (COALESCE(si.total_in, 0) - COALESCE(so.total_out, 0))
                    OR (COALESCE(si.total_in, 0) - COALESCE(so.total_out, 0)) < 0
                 ORDER BY p.product_code COLLATE "C\"""",
                (rs, rowNum) -> new InvariantViolation(
                        rs.getString("product_code"),
                        rs.getObject("actual_quantity", Long.class),
                        rs.getBigDecimal("total_in"),
                        rs.getBigDecimal("total_out")));
    }
}
