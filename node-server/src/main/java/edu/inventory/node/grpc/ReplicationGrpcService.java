package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.FetchReply;
import edu.inventory.contracts.v1.FetchRequest;
import edu.inventory.contracts.v1.ReplicationEvent;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.replication.NodeNotReplicaException;
import edu.inventory.node.replication.ReplicationApplyService;
import edu.inventory.node.replication.ReplicationFetchService;
import edu.inventory.node.replication.ReplicationFetchService.FetchResult;
import edu.inventory.node.replication.StaleEpochFetchException;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

import java.util.ArrayList;
import java.util.List;

/**
 * gRPC adapter for {@code ReplicationService} ({@code ApplyEvents} and {@code FetchEvents}).
 * Contains no SQL or business rules.
 */
@Service
public class ReplicationGrpcService extends ReplicationServiceGrpc.ReplicationServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(ReplicationGrpcService.class);

    private final EventCodec codec;
    private final ReplicationApplyService applyService;
    private final ReplicationFetchService fetchService;

    public ReplicationGrpcService(EventCodec codec, ReplicationApplyService applyService,
                                  ReplicationFetchService fetchService) {
        this.codec = codec;
        this.applyService = applyService;
        this.fetchService = fetchService;
    }

    @Override
    public void applyEvents(EventBatch request, StreamObserver<ApplyReply> responseObserver) {
        try {
            List<EventEnvelope> events = new ArrayList<>(request.getEventsCount());
            for (ReplicationEvent wire : request.getEventsList()) {
                events.add(codec.fromReplicationEvent(wire));
            }
            DeliveryReceipt receipt = applyService.applyEvents(
                    request.getSourceNodeId(),
                    request.getDestinationNodeId(),
                    request.getEpoch(),
                    events);
            responseObserver.onNext(ApplyReply.newBuilder()
                    .setResult(toProtoCode(receipt.code()))
                    .setEpoch(receipt.receiverEpoch())
                    .setLastAppliedSeq(receipt.lastAppliedSeq())
                    .setMessage(receipt.message() == null ? "" : receipt.message())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException error) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException());
        } catch (NodeNotReplicaException error) {
            responseObserver.onError(Status.FAILED_PRECONDITION.withDescription(error.getMessage()).asRuntimeException());
        } catch (NodeUnavailableException error) {
            responseObserver.onError(Status.UNAVAILABLE.withDescription(error.getMessage()).asRuntimeException());
        } catch (DataAccessResourceFailureException | CannotCreateTransactionException | TransactionSystemException error) {
            log.warn("ApplyEvents failed: node database is unavailable ({})", error.getMessage());
            responseObserver.onError(Status.UNAVAILABLE.withDescription("node database is unavailable").asRuntimeException());
        } catch (Exception error) {
            log.error("ApplyEvents failed unexpectedly", error);
            responseObserver.onError(Status.INTERNAL.withDescription("unexpected replication error").asRuntimeException());
        }
    }

    @Override
    public void fetchEvents(FetchRequest request, StreamObserver<FetchReply> responseObserver) {
        try {
            FetchResult result = fetchService.fetchEvents(
                    request.getRequestingNodeId(),
                    request.getEpoch(),
                    request.getAfterSeq(),
                    request.getLimit());
            FetchReply.Builder reply = FetchReply.newBuilder()
                    .setHighWatermarkSeq(result.highWatermarkSeq());
            for (EventEnvelope event : result.events()) {
                reply.addEvents(codec.toReplicationEvent(event));
            }
            responseObserver.onNext(reply.build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException error) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException());
        } catch (StaleEpochFetchException error) {
            responseObserver.onError(Status.FAILED_PRECONDITION.withDescription(error.getMessage()).asRuntimeException());
        } catch (NodeUnavailableException error) {
            responseObserver.onError(Status.UNAVAILABLE.withDescription(error.getMessage()).asRuntimeException());
        } catch (DataAccessResourceFailureException | CannotCreateTransactionException | TransactionSystemException error) {
            log.warn("FetchEvents failed: node database is unavailable ({})", error.getMessage());
            responseObserver.onError(Status.UNAVAILABLE.withDescription("node database is unavailable").asRuntimeException());
        } catch (Exception error) {
            log.error("FetchEvents failed unexpectedly", error);
            responseObserver.onError(Status.INTERNAL.withDescription("unexpected replication error").asRuntimeException());
        }
    }

    private static ApplyCode toProtoCode(ReplicationTransport.ApplyCode code) {
        return switch (code) {
            case APPLIED -> ApplyCode.APPLIED;
            case DUPLICATE -> ApplyCode.DUPLICATE;
            case GAP_DETECTED -> ApplyCode.GAP_DETECTED;
            case STALE_EPOCH -> ApplyCode.STALE_EPOCH;
            case CONFLICT -> ApplyCode.CONFLICT;
        };
    }
}
