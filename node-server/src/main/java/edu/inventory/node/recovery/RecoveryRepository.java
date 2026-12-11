package edu.inventory.node.recovery;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Clears node state tables before replaying from {@code seq = 1}
 * (docs/thiet-ke.md, section 6 "Phục hồi dữ liệu").
 */
@Repository
public class RecoveryRepository {

    /** Deletion order respects foreign keys: children before parents. */
    static final List<String> TABLES_TO_CLEAR = List.of(
            "processed_requests",
            "operation_log",
            "stock_in",
            "stock_out",
            "inventory",
            "products",
            "replication_progress",
            "epoch_history");

    private final JdbcTemplate jdbc;

    public RecoveryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Deletes all business, log, cursor and epoch history rows inside the caller's transaction. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void clearAllDataForReplay() {
        for (String table : TABLES_TO_CLEAR) {
            jdbc.update("DELETE FROM " + table);
        }
    }
}
