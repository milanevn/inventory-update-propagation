package edu.inventory.node.inventory;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.core.CommandResult;
import edu.inventory.node.core.CommandResult.Committed;
import edu.inventory.node.core.CommandResult.Rejected;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.RejectionCode;
import edu.inventory.node.replication.ReplicationLogRepository;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * T23 groundwork: duplicate requests by {@code request_id} (docs/thiet-ke.md section 4 "Ghi tại primary" step 3,
 * section 5 "Idempotency phía client"). A retry is answered from {@code processed_requests} even when the data
 * changed since; a replica stores the same request rows as the primary, so after promote a committed command is
 * still recognised while a rejected one (which has no event) is checked again. Promote itself is simulated by
 * updating {@code node_state} (no EPOCH_START, no epoch_history row); the run with a real promote waits for it.
 */
class RequestDeduplicationIT extends AbstractNodeIT {

    private static final Instant START = Instant.parse("2026-12-04T09:00:00Z");

    @TestBean(methodName = "simulatedClock") Clock clock;
    @Autowired JdbcTemplate jdbc;
    @Autowired InventoryCommandService commands;
    @Autowired NodeStateRepository nodeState;
    @Autowired EventApplier applier;
    @Autowired EventCodec codec;
    @Autowired ReplicationLogRepository log;
    @Autowired PlatformTransactionManager transactionManager;

    static Clock simulatedClock() {
        return new MutableClock();
    }

    @BeforeEach @AfterEach void resetNode() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory",
                "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        becomeNode("PRIMARY", 1, 0, 0);
        ((MutableClock) clock).setInstant(START);
    }

    @Test void retryReturnsTheStoredResultEvenAfterTheDataChanged() {
        commands.execute(create("P-01"));
        Command out = stockOut("P-01", 8);
        Command tooMuch = stockOut("P-01", 8);
        commands.execute(stockIn("P-01", 10));
        Committed first = assertInstanceOf(Committed.class, commands.execute(out));
        commands.execute(stockOut("P-01", 2));
        Rejected rejected = assertInstanceOf(Rejected.class, commands.execute(tooMuch));
        commands.execute(stockIn("P-01", 20));

        assertEquals(first, commands.execute(out));
        assertEquals(rejected, commands.execute(tooMuch));
        assertEquals(20L, stock("P-01"));
        assertEquals(5L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
    }

    @Test void replicaStoresTheSameRequestRowsAndRecognisesCommittedRetriesAfterPromote() {
        Command create = create("P-01");
        Command in = stockIn("P-01", 5);
        Command tooMuch = stockOut("P-01", 8);
        Command refill = stockIn("P-01", 5);
        Committed created = assertInstanceOf(Committed.class, commands.execute(create));
        Committed stocked = assertInstanceOf(Committed.class, commands.execute(in));
        assertEquals(RejectionCode.FAILED_PRECONDITION,
                assertInstanceOf(Rejected.class, commands.execute(tooMuch)).code());
        Committed refilled = assertInstanceOf(Committed.class, commands.execute(refill));
        List<Map<String, Object>> primaryRows = committedRequestRows();
        List<EventEnvelope> events = List.copyOf(log.findBySeqRange(1, 3).values());

        resetNode();
        becomeNode("REPLICA", 1, 0, 0);
        replicate(events);

        assertEquals(primaryRows, committedRequestRows());
        assertEquals(3L, jdbc.queryForObject("SELECT count(*) FROM processed_requests", Long.class));

        becomeNode("PRIMARY", 2, 3, 3);
        assertEquals(created, commands.execute(create));
        assertEquals(stocked, commands.execute(in));
        assertEquals(refilled, commands.execute(refill));
        assertEquals(3L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));

        // The rejection lived only on the old primary, so the new primary checks it again (section 5). Only the
        // epoch and "after the replicated log" are checked: a real promote also logs EPOCH_START, shifting the seq.
        Committed retried = assertInstanceOf(Committed.class, commands.execute(tooMuch));
        assertEquals(2L, retried.epoch());
        assertTrue(retried.seq() > 3, () -> "seq " + retried.seq());
        assertEquals("OUT-2-" + retried.seq(), retried.voucherNo());
        assertEquals(2L, stock("P-01"));
    }

    private void replicate(List<EventEnvelope> events) {
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        for (EventEnvelope sent : events) {
            EventEnvelope received = codec.fromReplicationEvent(codec.toReplicationEvent(sent));
            tx.executeWithoutResult(status -> {
                nodeState.lockForWrite();
                applier.apply(received, clock.instant());
                nodeState.markApplied(received.seq());
            });
        }
    }

    /** jsonb::text is PostgreSQL's normalised form, so equal text means equal documents. */
    private List<Map<String, Object>> committedRequestRows() {
        return jdbc.queryForList("""
                SELECT request_id, event_id, request_payload::text AS request, response_payload::text AS response
                  FROM processed_requests WHERE event_id IS NOT NULL ORDER BY request_id""");
    }

    private void becomeNode(String role, long epoch, long lastIssuedSeq, long lastAppliedSeq) {
        jdbc.update("UPDATE node_state SET role = ?, epoch = ?, last_issued_seq = ?, last_applied_seq = ?, "
                + "status = 'READY' WHERE singleton = TRUE", role, epoch, lastIssuedSeq, lastAppliedSeq);
    }

    private long stock(String code) {
        return jdbc.queryForObject("SELECT quantity FROM inventory WHERE product_code = ?", Long.class, code);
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
}
