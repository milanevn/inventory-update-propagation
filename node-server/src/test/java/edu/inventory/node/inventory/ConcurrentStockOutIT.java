package edu.inventory.node.inventory;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.node.support.AbstractNodeIT;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * T11: concurrent stock-outs beyond the stock. Writes are serialised by the {@code node_state} lock and
 * checked under it, so stock never goes negative, exactly {@code stock / quantity} commands commit with
 * contiguous seqs, and every other command is rejected with FAILED_PRECONDITION.
 *
 * <p>There are more clients than connections in the pool (Hikari default 10): requests waiting for a
 * connection must still finish within the connection timeout and never answer UNAVAILABLE.
 */
class ConcurrentStockOutIT extends AbstractNodeIT {

    private static final int CLIENTS = 16;
    private static final long STOCK = 10;
    private static final long QUANTITY = 3;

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

    /** T11. Repeated because a race shows up only in some interleavings. */
    @RepeatedTest(5)
    void stockNeverGoesNegativeUnderConcurrentStockOuts() throws Exception {
        execute(request(OperationType.CREATE_PRODUCT, "P-01", 0).setProductName("Laptop").setUnit("pcs").build());
        execute(request(OperationType.STOCK_IN, "P-01", STOCK).build());

        List<Status.Code> outcomes = concurrently(CLIENTS,
                i -> execute(request(OperationType.STOCK_OUT, "P-01", QUANTITY).build()));

        long committed = STOCK / QUANTITY;
        Map<Status.Code, Long> byCode = outcomes.stream().collect(Collectors.groupingBy(c -> c, Collectors.counting()));
        assertEquals(Map.of(Status.Code.OK, committed, Status.Code.FAILED_PRECONDITION, CLIENTS - committed), byCode);
        assertEquals(STOCK - committed * QUANTITY,
                jdbc.queryForObject("SELECT quantity FROM inventory WHERE product_code = 'P-01'", Long.class));
        assertEquals(committed, jdbc.queryForObject("SELECT count(*) FROM stock_out", Long.class));
        long events = 2 + committed;
        assertEquals(events, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals(events, jdbc.queryForObject("SELECT max(seq) FROM operation_log", Long.class), "seq has a gap");
        assertEquals(events, jdbc.queryForObject("SELECT last_issued_seq FROM node_state", Long.class));
        assertEquals(2L + CLIENTS, jdbc.queryForObject("SELECT count(*) FROM processed_requests", Long.class));
    }

    /**
     * A client retrying before its first attempt answered: the same request arrives several times at once.
     * The lock serialises them, so exactly one event is written and every attempt gets the same reply.
     */
    @RepeatedTest(3)
    void sameRequestSentConcurrentlyCommitsOnce() throws Exception {
        CommandRequest create = request(OperationType.CREATE_PRODUCT, "P-01", 0).setProductName("Laptop").setUnit("pcs").build();

        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<CommandReply> replies = new ArrayList<>();
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<CommandReply>> futures = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return stub.withDeadlineAfter(5, TimeUnit.SECONDS).executeCommand(create);
                }));
            }
            start.countDown();
            for (Future<CommandReply> future : futures) replies.add(future.get(30, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }

        assertEquals(1, replies.stream().distinct().count(), replies::toString);
        assertEquals(1L, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertEquals(1L, jdbc.queryForObject("SELECT count(*) FROM processed_requests", Long.class));
    }

    /** Runs {@code count} calls released at the same moment; returns OK or the gRPC status code of each. */
    private static List<Status.Code> concurrently(int count, Function<Integer, Object> call) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(count);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Status.Code>> futures = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int index = i;
                futures.add(pool.submit(() -> {
                    start.await();
                    try {
                        call.apply(index);
                        return Status.Code.OK;
                    } catch (StatusRuntimeException e) {
                        return e.getStatus().getCode();
                    }
                }));
            }
            start.countDown();
            List<Status.Code> outcomes = new ArrayList<>();
            for (Future<Status.Code> future : futures) outcomes.add(future.get(30, TimeUnit.SECONDS));
            return outcomes;
        } finally {
            pool.shutdownNow();
        }
    }

    private Object execute(CommandRequest request) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS).executeCommand(request);
    }

    private static CommandRequest.Builder request(OperationType operation, String code, long quantity) {
        return CommandRequest.newBuilder().setRequestId(UUID.randomUUID().toString())
                .setOperation(operation).setProductCode(code).setQuantity(quantity);
    }

    private void resetNode() {
        for (String table : List.of("processed_requests", "operation_log", "stock_in", "stock_out", "inventory", "products")) {
            jdbc.update("DELETE FROM " + table);
        }
        jdbc.update("UPDATE node_state SET role = 'PRIMARY', epoch = 1, last_issued_seq = 0, last_applied_seq = 0, "
                + "status = 'READY' WHERE singleton = TRUE");
    }
}
