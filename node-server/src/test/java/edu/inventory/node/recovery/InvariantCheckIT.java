package edu.inventory.node.recovery;

import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.EventPayload.StockOut;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.recovery.InvariantCheckService.CheckResult;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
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
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for startup and 30-second periodic inventory invariant checks (docs/thiet-ke.md,
 * section 6 "Phục hồi dữ liệu"): detection and quarantine for T12, gRPC UNAVAILABLE behaviour when
 * QUARANTINED, and REPEATABLE READ snapshot isolation under concurrent {@link EventApplier} writes.
 */
@TestPropertySource(properties = "recovery.invariant-check.enabled=true")
class InvariantCheckIT extends AbstractNodeIT {

    private static final Instant START = Instant.parse("2026-12-03T08:00:00Z");

    @TestBean(methodName = "simulatedClock")
    Clock clock;

    @Autowired JdbcTemplate jdbc;
    @Autowired NodeStateRepository nodeState;
    @Autowired EventApplier applier;
    @Autowired EventCodec codec;
    @Autowired InvariantCheckService checkService;
    @Autowired InvariantMonitor monitor;
    @Autowired PlatformTransactionManager transactionManager;

    private TransactionTemplate tx;
    private ManagedChannel channel;

    static Clock simulatedClock() {
        return new MutableClock(START, ZoneOffset.UTC);
    }

    @BeforeEach void setUp() {
        tx = new TransactionTemplate(transactionManager);
        monitor.stop();
        ((MutableClock) clock).setInstant(START);
        clearTables();
        monitor.start();
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
    }

    @AfterEach void tearDown() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
        monitor.stop();
        clearTables();
    }

    private void clearTables() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out",
                "inventory", "products", "epoch_history")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }

    @Test void validInventoryStaysReadyAcrossPeriodicChecks() {
        applyOnPrimary((epoch, seq) -> new ProductCreated("P-01", "Laptop", "pcs"));
        applyOnPrimary((epoch, seq) -> new StockIn("P-01", 10, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));
        applyOnPrimary((epoch, seq) -> new StockOut("P-01", 4, EventCodec.voucherNo(EventType.STOCK_OUT, epoch, seq)));

        ((MutableClock) clock).advance(Duration.ofSeconds(30));
        assertTrue(monitor.runIfDue());
        assertEquals("READY", nodeState.read().status());
        assertEquals(6L, inventoryStub().getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build())
                .getQuantity());
    }

    /** T12 (detection & quarantine): tampered stock triggers QUARANTINED after 30 s and blocks reads/writes. */
    @Test void tamperedInventoryQuarantinesNodeOnPeriodicCheckAndBlocksReadsWhileGetStatusAnswers() {
        jdbc.update("UPDATE node_state SET role = 'REPLICA' WHERE singleton = TRUE");
        applyOnReplica(1, new ProductCreated("P-01", "Laptop", "pcs"));
        applyOnReplica(2, new StockIn("P-01", 10, "IN-1-2"));
        applyOnReplica(3, new StockOut("P-01", 4, "OUT-1-3"));

        jdbc.update("UPDATE inventory SET quantity = 99 WHERE product_code = 'P-01'");

        ((MutableClock) clock).advance(Duration.ofSeconds(29));
        assertFalse(monitor.runIfDue());
        assertEquals("READY", nodeState.read().status());

        ((MutableClock) clock).advance(Duration.ofSeconds(1));
        assertTrue(monitor.runIfDue());
        assertEquals("QUARANTINED", nodeState.read().status());

        assertGrpcUnavailable(() -> inventoryStub()
                .getInventory(InventoryQuery.newBuilder().setProductCode("P-01").build()));
        assertGrpcUnavailable(() -> inventoryStub().listInventory(ListInventoryRequest.getDefaultInstance()));
        assertGrpcUnavailable(() -> inventoryStub().executeCommand(CommandRequest.newBuilder()
                .setRequestId(UUID.randomUUID().toString())
                .setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode("P-02").setProductName("Mouse").setUnit("pcs")
                .build()));

        NodeStatusReply status = NodeServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(3, TimeUnit.SECONDS)
                .getStatus(NodeStatusRequest.getDefaultInstance());
        assertEquals("QUARANTINED", status.getStatus());
        assertEquals("REPLICA", status.getRole());
    }

    @Test void detectsTamperedStockInStockOutMissingInventoryRowAndStartupCorruption() {
        // 1. Tampered stock_in making total_in - total_out != inventory (and negative)
        applyOnPrimary((epoch, seq) -> new ProductCreated("P-01", "Laptop", "pcs"));
        applyOnPrimary((epoch, seq) -> new StockIn("P-01", 10, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));
        applyOnPrimary((epoch, seq) -> new StockOut("P-01", 4, EventCodec.voucherNo(EventType.STOCK_OUT, epoch, seq)));
        jdbc.update("UPDATE stock_in SET quantity = 1 WHERE product_code = 'P-01'");

        CheckResult result = checkService.checkOnce();
        assertFalse(result.valid());
        assertEquals("QUARANTINED", result.status());
        assertEquals("P-01", result.violations().get(0).productCode());

        // 2. Startup check catches corruption present before node start()
        monitor.stop();
        clearTables();
        applyOnPrimary((epoch, seq) -> new ProductCreated("P-02", "Mouse", "pcs"));
        applyOnPrimary((epoch, seq) -> new StockIn("P-02", 5, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));
        jdbc.update("DELETE FROM inventory WHERE product_code = 'P-02'");

        monitor.start();
        assertEquals("QUARANTINED", nodeState.read().status());

        // 3. RESTORING node is left untouched by invariant check until replay finishes
        jdbc.update("UPDATE node_state SET status = 'RESTORING' WHERE singleton = TRUE");
        assertEquals("RESTORING", checkService.checkOnce().status());
        assertEquals("RESTORING", nodeState.read().status());
    }

    @Test void concurrentEventApplyAndInvariantCheckNeverFalselyQuarantine() throws Exception {
        applyOnPrimary((epoch, seq) -> new ProductCreated("P-01", "Laptop", "pcs"));

        // Deterministic overlap: check runs while an EventApplier transaction is uncommitted.
        CountDownLatch insideApplyTx = new CountDownLatch(1);
        CountDownLatch allowCommit = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> uncommittedWriter = pool.submit(() -> tx.executeWithoutResult(status -> {
                nodeState.lockForWrite();
                IssuedSeq issued = nodeState.issueNextSeq();
                EventEnvelope event = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(),
                        UUID.randomUUID(), new StockIn("P-01", 25, EventCodec.voucherNo(EventType.STOCK_IN, issued.epoch(), issued.seq())));
                applier.apply(event, clock.instant());
                insideApplyTx.countDown();
                try {
                    assertTrue(allowCommit.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }));

            assertTrue(insideApplyTx.await(5, TimeUnit.SECONDS));
            CheckResult duringWrite = checkService.checkOnce();
            assertTrue(duringWrite.valid(), () -> "False violation during concurrent apply: " + duringWrite);
            assertEquals("READY", nodeState.read().status());

            allowCommit.countDown();
            uncommittedWriter.get(5, TimeUnit.SECONDS);
            assertTrue(checkService.checkOnce().valid());

            // Continuous concurrent writer + invariant checker loop
            AtomicBoolean keepChecking = new AtomicBoolean(true);
            Future<?> checker = pool.submit(() -> {
                while (keepChecking.get()) {
                    CheckResult check = checkService.checkOnce();
                    assertTrue(check.valid(), () -> "False violation under load: " + check);
                }
            });
            for (int i = 0; i < 20; i++) {
                applyOnPrimary((epoch, seq) -> new StockIn("P-01", 2, EventCodec.voucherNo(EventType.STOCK_IN, epoch, seq)));
                applyOnPrimary((epoch, seq) -> new StockOut("P-01", 1, EventCodec.voucherNo(EventType.STOCK_OUT, epoch, seq)));
            }
            keepChecking.set(false);
            checker.get(5, TimeUnit.SECONDS);
            assertEquals("READY", nodeState.read().status());
        } finally {
            pool.shutdownNow();
        }
    }

    private InventoryServiceGrpc.InventoryServiceBlockingStub inventoryStub() {
        return InventoryServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private static void assertGrpcUnavailable(Executable call) {
        StatusRuntimeException error = assertThrows(StatusRuntimeException.class, call);
        assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode(), error::toString);
    }

    @FunctionalInterface
    private interface PayloadAt {
        EventPayload at(long epoch, long seq);
    }

    private void applyOnPrimary(PayloadAt payloadAt) {
        tx.executeWithoutResult(status -> {
            nodeState.lockForWrite();
            IssuedSeq issued = nodeState.issueNextSeq();
            EventEnvelope event = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(),
                    UUID.randomUUID(), payloadAt.at(issued.epoch(), issued.seq()));
            applier.apply(event, clock.instant());
        });
    }

    private void applyOnReplica(long seq, EventPayload payload) {
        tx.executeWithoutResult(status -> {
            nodeState.lockForWrite();
            EventEnvelope event = codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(), payload);
            applier.apply(event, clock.instant());
            nodeState.markApplied(seq);
        });
    }
}
