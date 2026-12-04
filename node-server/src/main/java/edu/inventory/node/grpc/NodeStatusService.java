package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.recovery.PromoteService;
import edu.inventory.node.recovery.PromoteService.PromotePreconditionException;
import edu.inventory.node.recovery.PromoteService.PromoteResult;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;

/** NodeService.GetStatus and NodeService.Promote. UpdatePolicy is not implemented yet (returns UNIMPLEMENTED). */
@Service
public class NodeStatusService extends NodeServiceGrpc.NodeServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(NodeStatusService.class);

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final PromoteService promoteService;

    public NodeStatusService(NodeProperties properties, NodeStateRepository nodeState, PromoteService promoteService) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.promoteService = promoteService;
    }

    @Override
    public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> responseObserver) {
        NodeState state;
        try {
            state = nodeState.read();
        } catch (Exception error) {
            log.warn("GetStatus failed: node database is unavailable ({})", error.getMessage());
            responseObserver.onError(Status.UNAVAILABLE.withDescription("node database is unavailable").asRuntimeException());
            return;
        }
        String role = state.role() == null ? "" : state.role();
        responseObserver.onNext(NodeStatusReply.newBuilder()
                .setNodeId(properties.id())
                .setRole(role)
                .setEpoch(state.epoch())
                .setLastIssuedSeq(state.lastIssuedSeq())
                .setLastAppliedSeq(state.lastAppliedSeq())
                .setStatus(state.status())
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void promote(PromoteRequest request, StreamObserver<PromoteReply> responseObserver) {
        try {
            PromoteResult result = promoteService.promote(request.getExpectedEpoch());
            responseObserver.onNext(PromoteReply.newBuilder()
                    .setNodeId(result.nodeId())
                    .setNewEpoch(result.newEpoch())
                    .setStartSeq(result.startSeq())
                    .setS4SourceNodeId(result.s4SourceNodeId())
                    .build());
            responseObserver.onCompleted();
        } catch (PromotePreconditionException e) {
            responseObserver.onError(Status.FAILED_PRECONDITION.withDescription(e.getMessage()).asRuntimeException());
        } catch (NodeUnavailableException e) {
            responseObserver.onError(Status.UNAVAILABLE.withDescription(e.getMessage()).asRuntimeException());
        } catch (DataAccessException | TransactionException e) {
            log.warn("Promote failed: node database is unavailable ({})", e.getMessage());
            responseObserver.onError(Status.UNAVAILABLE.withDescription("node database is unavailable").asRuntimeException());
        } catch (Exception e) {
            log.error("Promote failed unexpectedly", e);
            responseObserver.onError(Status.INTERNAL.withDescription("unexpected promote error").asRuntimeException());
        }
    }
}
