package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.policy.PolicyUpdateService;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.regex.Pattern;

/** NodeService status and runtime policy update RPCs. Promote is not implemented yet. */
@Service
public class NodeStatusService extends NodeServiceGrpc.NodeServiceImplBase {
    private static final Logger log = LoggerFactory.getLogger(NodeStatusService.class);
    private static final Pattern UUID_PATTERN = Pattern.compile("(?i)^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$");

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final PolicyUpdateService policyUpdates;

    public NodeStatusService(NodeProperties properties, NodeStateRepository nodeState, PolicyUpdateService policyUpdates) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.policyUpdates = policyUpdates;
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
    public void updatePolicy(PolicyUpdateRequest request, StreamObserver<PolicyUpdateReply> responseObserver) {
        try {
            PolicyParameter parameter = switch (request.getPolicyType()) {
                case DELAY_SECONDS -> PolicyParameter.DELAY_SECONDS;
                case BATCH_SIZE -> PolicyParameter.BATCH_SIZE;
                default -> throw new IllegalArgumentException("policy_type is required");
            };
            UUID requestId;
            try {
                String value = request.getAdminRequestId();
                if (!UUID_PATTERN.matcher(value).matches()) throw new IllegalArgumentException();
                requestId = UUID.fromString(value);
            } catch (IllegalArgumentException error) {
                throw new IllegalArgumentException("admin_request_id must be a UUID", error);
            }
            var result = policyUpdates.update(requestId, parameter, request.getNewValue());
            responseObserver.onNext(PolicyUpdateReply.newBuilder()
                    .setAccepted(result.accepted())
                    .setConfigurationVersion(result.configurationVersion())
                    .setMessage("policy updated")
                    .build());
            responseObserver.onCompleted();
        } catch (RuntimeException error) {
            responseObserver.onError(InventoryGrpcService.toStatus(error));
        }
    }
}
