package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.core.RequestId;
import edu.inventory.node.policy.PolicyConfigurationRepository;
import edu.inventory.node.policy.PolicyUpdateService;
import edu.inventory.node.recovery.PromoteService;
import edu.inventory.node.recovery.PromoteService.PromotePreconditionException;
import edu.inventory.node.recovery.PromoteService.PromoteResult;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;

import java.util.UUID;

/** NodeService.GetStatus, NodeService.UpdatePolicy and NodeService.Promote. */
@Service
public class NodeStatusService extends NodeServiceGrpc.NodeServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(NodeStatusService.class);

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final PolicyUpdateService policyUpdates;
    private final PromoteService promoteService;
    private final PolicyConfigurationRepository policyConfiguration;

    public NodeStatusService(NodeProperties properties, NodeStateRepository nodeState,
                             PolicyUpdateService policyUpdates, PromoteService promoteService,
                             PolicyConfigurationRepository policyConfiguration) {
        this.policyConfiguration = policyConfiguration;
        this.properties = properties;
        this.nodeState = nodeState;
        this.policyUpdates = policyUpdates;
        this.promoteService = promoteService;
    }

    @Override
    public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> responseObserver) {
        NodeState state;
        PolicyConfigurationRepository.Values policy;
        try {
            state = nodeState.read();
            policy = policyConfiguration.currentValues();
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
                .setDelaySeconds(policy.delaySeconds())
                .setBatchSize(policy.batchSize())
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void updatePolicy(PolicyUpdateRequest request, StreamObserver<PolicyUpdateReply> responseObserver) {
        try {
            PolicyParameter parameter = switch (request.getPolicyType()) {
                case DELAY_SECONDS -> PolicyParameter.DELAY_SECONDS;
                case BATCH_SIZE -> PolicyParameter.BATCH_SIZE;
                default -> throw new edu.inventory.node.core.InvalidRequestException("policy_type is required");
            };
            UUID requestId = RequestId.parse(request.getAdminRequestId(), "admin_request_id");
            var result = policyUpdates.update(requestId, parameter, request.getNewValue());
            responseObserver.onNext(PolicyUpdateReply.newBuilder()
                    .setAccepted(result.accepted())
                    .setConfigurationVersion(result.configurationVersion())
                    .setMessage("policy updated")
                    .build());
            responseObserver.onCompleted();
        } catch (RuntimeException error) {
            responseObserver.onError(toPolicyStatus(error));
        }
    }

    private static StatusRuntimeException toPolicyStatus(RuntimeException error) {
        if (error instanceof edu.inventory.node.core.InvalidRequestException) {
            return Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException();
        }
        return InventoryGrpcService.toStatus(error);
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
