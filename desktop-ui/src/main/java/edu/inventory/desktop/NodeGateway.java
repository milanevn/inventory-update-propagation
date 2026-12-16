package edu.inventory.desktop;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Blocking gRPC calls to the nodes (docs/thiet-ke.md, section 5). Channels are kept open between calls because the
 * window polls every node every second or two. Deadlines follow the CLI: {@code GetStatus} 3 seconds, the rest 5.
 * Plaintext, like the CLI: trusted LAN only.
 */
final class NodeGateway implements AutoCloseable {
    static final String LOCAL_CLUSTER_TOKEN = "local_only_change_me";
    private static final long STATUS_DEADLINE_SECONDS = 3;
    private static final long RPC_DEADLINE_SECONDS = 5;

    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final String clusterToken;

    NodeGateway(String clusterToken) {
        this.clusterToken = clusterToken;
    }

    /** {@code CLUSTER_TOKEN}, else the local default (the same as the node's and the CLI's). */
    static String tokenFrom(Map<String, String> environment) {
        String token = environment.get("CLUSTER_TOKEN");
        return token == null || token.isBlank() ? LOCAL_CLUSTER_TOKEN : token;
    }

    NodeStatusReply status(String target) {
        return NodeServiceGrpc.newBlockingStub(channel(target))
                .withDeadlineAfter(STATUS_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .getStatus(NodeStatusRequest.getDefaultInstance());
    }

    ListInventoryReply listInventory(String target) {
        return InventoryServiceGrpc.newBlockingStub(channel(target))
                .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .listInventory(ListInventoryRequest.getDefaultInstance());
    }

    CommandReply execute(String target, CommandRequest request) {
        return InventoryServiceGrpc.newBlockingStub(channel(target))
                .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS).executeCommand(request);
    }

    PolicyUpdateReply updatePolicy(String target, PolicyUpdateRequest request) {
        return NodeServiceGrpc.newBlockingStub(channel(target))
                .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS).updatePolicy(request);
    }

    PromoteReply promote(String target, long expectedEpoch) {
        return NodeServiceGrpc.newBlockingStub(channel(target))
                .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .promote(PromoteRequest.newBuilder().setExpectedEpoch(expectedEpoch).build());
    }

    private ManagedChannel channel(String target) {
        Metadata authorization = authorization(clusterToken);
        return channels.computeIfAbsent(target, t -> {
            try {
                return ManagedChannelBuilder.forTarget(t).usePlaintext()
                        .intercept(MetadataUtils.newAttachHeadersInterceptor(authorization)).build();
            } catch (IllegalArgumentException e) {
                throw Status.INVALID_ARGUMENT.withDescription("bad address " + t + ": " + e.getMessage())
                        .asRuntimeException();
            }
        });
    }

    /** A token outside printable ASCII cannot travel in a gRPC header. */
    static Metadata authorization(String token) {
        if (!token.chars().allMatch(c -> c >= 0x20 && c <= 0x7E)) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("CLUSTER_TOKEN must contain printable ASCII characters only")
                    .asRuntimeException();
        }
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        return headers;
    }

    static String describe(StatusRuntimeException e) {
        Status status = e.getStatus();
        return status.getCode() + (status.getDescription() == null ? "" : " " + status.getDescription());
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.clear();
    }
}
