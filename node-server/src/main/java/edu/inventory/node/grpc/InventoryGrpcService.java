package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryItem;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.domain.EventType;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.CommandResult;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.NotPrimaryException;
import edu.inventory.node.inventory.Command;
import edu.inventory.node.inventory.InvalidRequestException;
import edu.inventory.node.inventory.InventoryCommandService;
import edu.inventory.node.inventory.InventoryList;
import edu.inventory.node.inventory.InventoryQueryService;
import edu.inventory.node.inventory.InventoryRead;
import edu.inventory.node.inventory.ProductNotFoundException;
import edu.inventory.node.inventory.StockItem;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

import java.util.function.Supplier;

/**
 * InventoryService adapter: maps protobuf to the inventory package, results and exceptions to replies and
 * gRPC status codes (docs/thiet-ke.md, section 5). No SQL and no business rules here.
 */
@Service
public class InventoryGrpcService extends InventoryServiceGrpc.InventoryServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(InventoryGrpcService.class);

    private final NodeProperties properties;
    private final InventoryQueryService queries;
    private final InventoryCommandService commands;

    public InventoryGrpcService(NodeProperties properties, InventoryQueryService queries,
                                InventoryCommandService commands) {
        this.properties = properties;
        this.queries = queries;
        this.commands = commands;
    }

    /**
     * A committed command answers {@link CommandReply} with {@code committed = true}; a command rejected after
     * checking the data answers the gRPC status of its {@code RejectionCode}, after its result was committed.
     */
    @Override
    public void executeCommand(CommandRequest request, StreamObserver<CommandReply> responseObserver) {
        respond(responseObserver, () -> {
            Command command = Command.parse(request.getRequestId(), operation(request), request.getProductCode(),
                    request.getProductName(), request.getUnit(), request.getQuantity());
            return switch (commands.execute(command)) {
                case CommandResult.Committed c -> CommandReply.newBuilder()
                        .setCommitted(true)
                        .setEventId(c.eventId().toString())
                        .setEpoch(c.epoch())
                        .setSeq(c.seq())
                        .setVoucherNo(c.voucherNo() == null ? "" : c.voucherNo())
                        .build();
                case CommandResult.Rejected r ->
                        throw Status.fromCode(Status.Code.valueOf(r.code().name())).withDescription(r.message())
                                .asRuntimeException();
            };
        });
    }

    /** {@code null} for OPERATION_UNSPECIFIED and unknown values; {@link Command#parse} rejects those. */
    private static EventType operation(CommandRequest request) {
        return switch (request.getOperation()) {
            case CREATE_PRODUCT -> EventType.CREATE_PRODUCT;
            case STOCK_IN -> EventType.STOCK_IN;
            case STOCK_OUT -> EventType.STOCK_OUT;
            case POLICY_CHANGE -> EventType.POLICY_CHANGE;
            case EPOCH_START -> EventType.EPOCH_START;
            default -> null;
        };
    }

    @Override
    public void getInventory(InventoryQuery request, StreamObserver<InventoryReply> responseObserver) {
        respond(responseObserver, () -> {
            InventoryRead read = queries.getInventory(request.getProductCode());
            StockItem item = read.item().orElseThrow();
            return InventoryReply.newBuilder()
                    .setProductCode(item.productCode())
                    .setProductName(item.productName())
                    .setUnit(item.unit())
                    .setQuantity(item.quantity())
                    .setNodeId(properties.id())
                    .setEpoch(read.position().epoch())
                    .setLastAppliedSeq(read.position().lastAppliedSeq())
                    .build();
        });
    }

    @Override
    public void listInventory(ListInventoryRequest request, StreamObserver<ListInventoryReply> responseObserver) {
        respond(responseObserver, () -> {
            InventoryList list = queries.listInventory();
            ListInventoryReply.Builder reply = ListInventoryReply.newBuilder()
                    .setNodeId(properties.id())
                    .setEpoch(list.position().epoch())
                    .setLastAppliedSeq(list.position().lastAppliedSeq());
            for (StockItem item : list.items()) {
                reply.addItems(InventoryItem.newBuilder()
                        .setProductCode(item.productCode())
                        .setProductName(item.productName())
                        .setUnit(item.unit())
                        .setQuantity(item.quantity()));
            }
            return reply.build();
        });
    }

    private <T> void respond(StreamObserver<T> responseObserver, Supplier<T> call) {
        T reply;
        try {
            reply = call.get();
        } catch (RuntimeException error) {
            responseObserver.onError(toStatus(error));
            return;
        }
        responseObserver.onNext(reply);
        responseObserver.onCompleted();
    }

    static StatusRuntimeException toStatus(RuntimeException error) {
        Status status = switch (error) {
            case StatusRuntimeException e -> e.getStatus();
            case InvalidRequestException e -> Status.INVALID_ARGUMENT.withDescription(e.getMessage());
            case IllegalArgumentException e -> Status.INVALID_ARGUMENT.withDescription(e.getMessage());
            case ProductNotFoundException e -> Status.NOT_FOUND.withDescription(e.getMessage());
            case NotPrimaryException e -> Status.FAILED_PRECONDITION.withDescription(e.getMessage());
            case NodeUnavailableException e -> Status.UNAVAILABLE.withDescription(e.getMessage());
            // A lost or unreachable database surfaces as DataAccessResourceFailureException (getting a connection,
            // a statement, or a commit whose SQLState is translated), CannotCreateTransactionException (opening the
            // transaction) or TransactionSystemException (a commit failure that is not translated). After a failed
            // commit the outcome is unknown: the client retries with the same request_id and gets the stored result
            // if the commit did happen.
            case DataAccessResourceFailureException e -> databaseUnavailable(e);
            case CannotCreateTransactionException e -> databaseUnavailable(e);
            case TransactionSystemException e -> databaseUnavailable(e);
            default -> {
                log.error("unexpected error", error);
                yield Status.INTERNAL.withDescription("internal error");
            }
        };
        return status.asRuntimeException();
    }

    private static Status databaseUnavailable(RuntimeException error) {
        log.warn("node database is unavailable ({})", error.getMessage());
        return Status.UNAVAILABLE.withDescription("node database is unavailable");
    }
}
