package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload;
import edu.inventory.node.core.OperationLogRepository;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.support.AbstractNodeIT;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Batch boundaries and policy history are read from the source node's durable operation log. */
class BatchReplicationPolicyIT extends AbstractNodeIT {

    @Autowired BatchReplicationPolicy policy;
    @Autowired PolicyHistoryReader policyHistory;
    @Autowired EventCodec codec;
    @Autowired OperationLogRepository operationLog;
    @Autowired JdbcTemplate jdbc;
    @Autowired PlatformTransactionManager transactionManager;

    @BeforeEach @AfterEach
    void clearOperationLog() {
        jdbc.update("DELETE FROM operation_log");
    }

    @Test
    void readsPolicyHistoryFromOperationLogAndRecreatedPolicyReturnsSameBoundary() {
        EventEnvelope change = policyChange(1, 2);
        EventEnvelope first = business(2);
        EventEnvelope second = business(3);
        EventEnvelope third = business(4);
        append(change, first, second, third);
        List<CommittedEvent> candidates = List.of(committed(change), committed(first), committed(second), committed(third));
        long rowsBefore = jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class);

        List<CommittedEvent> firstBatch = policy.selectBatch(0, candidates, Instant.EPOCH);
        List<CommittedEvent> recreatedBatch = new BatchReplicationPolicy(policyHistory, codec)
                .selectBatch(0, candidates, Instant.MAX);

        assertEquals(List.of(1L, 2L, 3L), sequences(firstBatch));
        assertEquals(firstBatch, recreatedBatch);
        assertEquals(rowsBefore, jdbc.queryForObject("SELECT count(*) FROM operation_log", Long.class));
        assertTrue(jdbc.queryForObject("SELECT to_regclass('replication_batch') IS NULL", Boolean.class));
    }

    private void append(EventEnvelope... events) {
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        tx.executeWithoutResult(status -> {
            for (EventEnvelope event : events) operationLog.append(event, Instant.EPOCH);
        });
    }

    private EventEnvelope policyChange(long seq, int batchSize) {
        return codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(),
                new EventPayload.PolicyChanged(PolicyParameter.BATCH_SIZE, batchSize, 2));
    }

    private EventEnvelope business(long seq) {
        return codec.envelope(UUID.randomUUID(), 1, seq, UUID.randomUUID(),
                new EventPayload.ProductCreated("P-" + seq, "Item", "pcs"));
    }

    private CommittedEvent committed(EventEnvelope event) {
        return new CommittedEvent(event, Instant.EPOCH);
    }

    private List<Long> sequences(List<CommittedEvent> events) {
        return events.stream().map(event -> event.envelope().seq()).toList();
    }
}
