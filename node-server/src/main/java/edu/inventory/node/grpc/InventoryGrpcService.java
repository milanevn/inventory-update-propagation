package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.InventoryItem;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.inventory.InvalidRequestException;
import edu.inventory.node.inventory.InventoryQueryService;
import edu.inventory.node.inventory.InventoryList;
import edu.inventory.node.inventory.InventoryRead;
import edu.inventory.node.inventory.StockItem;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.inventory.ProductNotFoundException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.stereotype.Service;

import java.util.function.Supplier;

/**
 * InventoryService adapter: maps protobuf to the inventory package and its exceptions to gRPC status codes
 * (docs/thiet-ke.md, section 5). ExecuteCommand is not implemented yet (returns UNIMPLEMENTED).
 */
@Service
public class InventoryGrpcService extends InventoryServiceGrpc.InventoryServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(InventoryGrpcService.class);

    private final NodeProperties properties;
    private final InventoryQueryService queries;

    public InventoryGrpcService(NodeProperties properties, InventoryQueryService queries) {
        this.properties = properties;
        this.queries = queries;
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
            case InvalidRequestException e -> Status.INVALID_ARGUMENT.withDescription(e.getMessage());
            case ProductNotFoundException e -> Status.NOT_FOUND.withDescription(e.getMessage());
            case NodeUnavailableException e -> Status.UNAVAILABLE.withDescription(e.getMessage());
            case DataAccessResourceFailureException e -> {
                log.warn("node database is unavailable ({})", e.getMessage());
                yield Status.UNAVAILABLE.withDescription("node database is unavailable");
            }
            default -> {
                log.error("unexpected error", error);
                yield Status.INTERNAL.withDescription("internal error");
            }
        };
        return status.asRuntimeException();
    }
}
