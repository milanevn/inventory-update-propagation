package edu.inventory.node.grpc;

import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.NotPrimaryException;
import edu.inventory.node.inventory.InvalidRequestException;
import edu.inventory.node.inventory.ProductNotFoundException;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Exception to gRPC status mapping (docs/thiet-ke.md section 5); failures not reproducible in an IT. */
class InventoryGrpcServiceTest {

    @Test void exceptionsMapToTheDesignedStatusCodes() {
        assertEquals(Status.Code.INVALID_ARGUMENT, code(new InvalidRequestException("x")));
        assertEquals(Status.Code.NOT_FOUND, code(new ProductNotFoundException("P-404")));
        assertEquals(Status.Code.FAILED_PRECONDITION, code(new NotPrimaryException("x")));
        assertEquals(Status.Code.UNAVAILABLE, code(new NodeUnavailableException("x")));
        assertEquals(Status.Code.INTERNAL, code(new IllegalStateException("bug")));
    }

    /** The node's own database is down: reads fail getting a connection, writes fail opening the transaction. */
    @Test void databaseUnavailableIsUnavailable() {
        assertEquals(Status.Code.UNAVAILABLE, code(new CannotGetJdbcConnectionException("down")));
        assertEquals(Status.Code.UNAVAILABLE, code(new DataAccessResourceFailureException("down")));
        assertEquals(Status.Code.UNAVAILABLE, code(new CannotCreateTransactionException("down")));
    }

    private static Status.Code code(RuntimeException error) {
        return InventoryGrpcService.toStatus(error).getStatus().getCode();
    }
}
