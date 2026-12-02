package edu.inventory.node.core;

import edu.inventory.node.core.ProcessedRequestRepository.StoredRequest;
import edu.inventory.node.support.AbstractNodeIT;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Request deduplication store shared by every write path (docs/thiet-ke.md section 4, step 3). Groundwork for T01, T23. */
class ProcessedRequestRepositoryIT extends AbstractNodeIT {

    @Autowired JdbcTemplate jdbc;
    @Autowired ProcessedRequestRepository repository;
    @Autowired PlatformTransactionManager transactionManager;

    private TransactionTemplate tx;

    @BeforeEach @AfterEach void reset() {
        tx = new TransactionTemplate(transactionManager);
        jdbc.update("DELETE FROM processed_requests");
    }

    @Test void rejectedRequestIsStoredWithoutEventAndFoundByJsonbComparison() {
        UUID requestId = UUID.randomUUID();
        String request = "{\"operation\":\"STOCK_OUT\",\"productCode\":\"P-01\",\"quantity\":9}";
        String response = "{\"committed\":false,\"code\":\"FAILED_PRECONDITION\",\"message\":\"Not enough stock\"}";

        tx.executeWithoutResult(status -> repository.insertRejected(requestId, request, response));

        assertNull(jdbc.queryForObject("SELECT event_id FROM processed_requests WHERE request_id = ?", UUID.class,
                requestId));
        Optional<StoredRequest> sameReordered = tx.execute(status -> repository.find(requestId,
                "{\"quantity\":9,\"productCode\":\"P-01\",\"operation\":\"STOCK_OUT\"}"));
        assertTrue(sameReordered.orElseThrow().sameRequest());
        assertTrue(jdbc.queryForObject("SELECT CAST(? AS jsonb) = CAST(? AS jsonb)", Boolean.class,
                sameReordered.orElseThrow().responsePayload(), response));
        assertFalse(tx.execute(status -> repository.find(requestId,
                "{\"operation\":\"STOCK_OUT\",\"productCode\":\"P-01\",\"quantity\":8}")).orElseThrow().sameRequest());
        assertEquals(Optional.empty(), tx.execute(status -> repository.find(UUID.randomUUID(), request)));
        assertThrows(IllegalTransactionStateException.class,
                () -> repository.insertRejected(UUID.randomUUID(), request, response));
    }
}
