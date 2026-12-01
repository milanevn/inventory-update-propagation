package edu.inventory.node.inventory;

import edu.inventory.node.core.CommandResult;
import edu.inventory.node.core.CommandResult.Committed;
import edu.inventory.node.core.CommandResult.Rejected;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.NotPrimaryException;
import edu.inventory.node.core.RejectionCode;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T01: write path on the primary (docs/thiet-ke.md section 4 "Ghi tại primary"). Each committed command is
 * exactly one event with a contiguous seq in the same transaction as the data; a rejected command stores only
 * its result; a command that is not accepted at all leaves no row.
 */
@Import(InventoryCommandIT.CommitSignals.class)
class InventoryCommandIT extends AbstractNodeIT {

    private static final Instant START = Instant.parse("2026-12-01T09:00:00Z");

    @TestBean(methodName = "simulatedClock") Clock clock;
    @Autowired JdbcTemplate jdbc;
    @Autowired InventoryCommandService commands;
    @Autowired CommitSignals signals;
    @Autowired PlatformTransactionManager transactionManager;

    static Clock simulatedClock() {
        return new MutableClock();
    }

    @BeforeEach @AfterEach void resetNode() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory", "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
        ((MutableClock) clock).setInstant(START);
        signals.seqs.clear();
    }

    @Test void committedCommandsWriteDataLogAndResultWithContiguousSeq() {
        Committed create = committed(execute(create("P-01")));
        ((MutableClock) clock).advance(Duration.ofSeconds(2));
        Committed in = committed(execute(stockIn("P-01", 10)));
        Committed out = committed(execute(stockOut("P-01", 4)));

        assertEquals(List.of(1L, 2L, 3L), List.of(create.seq(), in.seq(), out.seq()));
        assertNull(create.voucherNo());
        assertEquals("IN-1-2", in.voucherNo());
        assertEquals("OUT-1-3", out.voucherNo());
        assertEquals(6L, stock("P-01"));
        assertEquals(List.of(1L, 2L, 3L), jdbc.queryForList("SELECT seq FROM operation_log ORDER BY seq", Long.class));
        assertEquals(START, committedAt(1));
        assertEquals(START.plusSeconds(2), committedAt(2));
        assertEquals(3L, jdbc.queryForObject("SELECT count(*) FROM processed_requests WHERE event_id IS NOT NULL", Long.class));
        assertEquals(Map.of("last_issued_seq", 3L, "last_applied_seq", 3L),
                jdbc.queryForMap("SELECT last_issued_seq, last_applied_seq FROM node_state"));
        assertEquals(List.of(1L, 2L, 3L), signals.seqs);
    }

    @Test void rejectedCommandsStoreOnlyTheirResultAndLeaveNoSeqGap() {
        execute(create("P-01"));
        execute(stockIn("P-01", 5));

        Command duplicate = create("P-01");
        Command missingIn = stockIn("P-404", 1);
        Command missingOut = stockOut("P-404", 1);
        Command tooMuch = stockOut("P-01", 6);
        assertRejected(RejectionCode.ALREADY_EXISTS, execute(duplicate));
        assertRejected(RejectionCode.NOT_FOUND, execute(missingIn));
        assertRejected(RejectionCode.NOT_FOUND, execute(missingOut));
        assertRejected(RejectionCode.FAILED_PRECONDITION, execute(tooMuch));
        Committed next = committed(execute(stockOut("P-01", 5)));

        assertEquals(3, next.seq());
        assertEquals(0L, stock("P-01"));
        assertEquals(List.of(1L, 2L, 3L), jdbc.queryForList("SELECT seq FROM operation_log ORDER BY seq", Long.class));
        for (Command rejected : List.of(duplicate, missingIn, missingOut, tooMuch)) {
            assertTrue(jdbc.queryForObject("""
                    SELECT event_id IS NULL AND (response_payload ->> 'committed')::boolean = FALSE
                      FROM processed_requests WHERE request_id = ?""", Boolean.class, rejected.requestId()));
        }
        assertEquals(List.of(1L, 2L, 3L), signals.seqs);
    }

    @Test void retriedRequestGetsTheStoredResultWithoutNewEvent() {
        Command create = create("P-01");
        Command tooMuch = stockOut("P-01", 1);
        CommandResult first = execute(create);
        CommandResult rejected = execute(tooMuch);

        assertEquals(first, execute(create));
        assertEquals(rejected, execute(tooMuch));
        assertThrows(InvalidRequestException.class,
                () -> execute(new Command.CreateProduct(create.requestId(), "P-01", "Other name", "pcs")));

        assertEquals(1L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals(2L, jdbc.queryForObject("SELECT count(*) FROM processed_requests", Long.class));
        assertEquals(List.of(1L), signals.seqs);
    }

    /** Stock is BIGINT: a stock-in that would overflow it is rejected like other data checks, not an INTERNAL error. */
    @Test void stockInBeyondTheMaximumStockIsRejected() {
        execute(create("P-01"));
        execute(stockIn("P-01", 5));
        Command overflow = stockIn("P-01", Long.MAX_VALUE);

        CommandResult rejected = execute(overflow);

        assertRejected(RejectionCode.FAILED_PRECONDITION, rejected);
        assertEquals(rejected, execute(overflow));
        assertEquals(5L, stock("P-01"));
        assertEquals(2L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));

        Committed upToTheMaximum = committed(execute(stockIn("P-01", Long.MAX_VALUE - 5)));
        assertEquals(3, upToTheMaximum.seq());
        assertEquals(Long.MAX_VALUE, stock("P-01"));
    }

    @Test void replicaOrUnavailableNodeWritesNothing() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA' WHERE singleton = TRUE");
        assertThrows(NotPrimaryException.class, () -> execute(create("P-01")));

        jdbc.update("UPDATE node_state SET role = 'PRIMARY', status = 'QUARANTINED' WHERE singleton = TRUE");
        assertThrows(NodeUnavailableException.class, () -> execute(create("P-01")));

        // Status is checked before role: a RESTORING replica is unavailable, not just "not the primary" (section 5).
        jdbc.update("UPDATE node_state SET role = 'REPLICA', status = 'RESTORING' WHERE singleton = TRUE");
        assertThrows(NodeUnavailableException.class, () -> execute(create("P-01")));

        assertNothingWritten();
    }

    @Test void rolledBackTransactionWakesNobody() {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            execute(create("P-01"));
            status.setRollbackOnly();
        });

        assertNothingWritten();
        assertEquals(List.of(), signals.seqs);
    }

    private CommandResult execute(Command command) {
        return commands.execute(command);
    }

    private static Command create(String code) {
        return new Command.CreateProduct(UUID.randomUUID(), code, "Laptop", "pcs");
    }

    private static Command stockIn(String code, long quantity) {
        return new Command.StockIn(UUID.randomUUID(), code, quantity);
    }

    private static Command stockOut(String code, long quantity) {
        return new Command.StockOut(UUID.randomUUID(), code, quantity);
    }

    private static Committed committed(CommandResult result) {
        return assertInstanceOf(Committed.class, result);
    }

    private static void assertRejected(RejectionCode code, CommandResult result) {
        assertEquals(code, assertInstanceOf(Rejected.class, result).code());
    }

    private long stock(String code) {
        return jdbc.queryForObject("SELECT quantity FROM inventory WHERE product_code = ?", Long.class, code);
    }

    private Instant committedAt(long seq) {
        return jdbc.queryForObject("SELECT committed_at FROM operation_log WHERE seq = ?", OffsetDateTime.class, seq)
                .toInstant();
    }

    private void assertNothingWritten() {
        for (String table : List.of("products", "operation_log", "processed_requests")) {
            assertEquals(0L, jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class), table);
        }
        assertEquals(0L, jdbc.queryForObject("SELECT last_issued_seq FROM node_state", Long.class));
    }

    /**
     * Stands in for the send worker of TV2-02: records what it is woken for. Registered with {@code @Import}
     * (AbstractNodeIT names its classes, so nested configurations are not picked up); the listener defaults to AFTER_COMMIT.
     */
    @TestConfiguration(proxyBeanMethods = false)
    static class CommitSignals {
        final List<Long> seqs = new CopyOnWriteArrayList<>();

        @TransactionalEventListener
        void onCommitted(EventsCommitted signal) {
            seqs.add(signal.lastSeq());
        }
    }
}
