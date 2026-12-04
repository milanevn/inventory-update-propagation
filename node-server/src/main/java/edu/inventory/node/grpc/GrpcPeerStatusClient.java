package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.recovery.PeerStatusClient;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** gRPC implementation of {@link PeerStatusClient} using {@code cluster.peers.s1..s4} and a 3 s deadline. */
@Component
public class GrpcPeerStatusClient implements PeerStatusClient {
    private static final Logger log = LoggerFactory.getLogger(GrpcPeerStatusClient.class);

    private final ClusterProperties clusterProperties;

    public GrpcPeerStatusClient(ClusterProperties clusterProperties) {
        this.clusterProperties = clusterProperties;
    }

    @Override
    public Optional<PeerStatus> fetchStatus(String nodeId) {
        Optional<String> target = clusterProperties.endpointFor(nodeId);
        if (target.isEmpty()) {
            return Optional.empty();
        }
        ManagedChannel channel = null;
        try {
            channel = ManagedChannelBuilder.forTarget(target.get()).usePlaintext().build(); // local LAN only
            NodeStatusReply reply = NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance());
            if (reply.getNodeId().isBlank() || reply.getEpoch() < 1
                    || reply.getLastIssuedSeq() < 0 || reply.getLastAppliedSeq() < 0
                    || reply.getStatus().isBlank()) {
                log.warn("Peer {} ({}) returned invalid GetStatus reply: node_id={} epoch={} status={}",
                        nodeId, target.get(), reply.getNodeId(), reply.getEpoch(), reply.getStatus());
                return Optional.empty();
            }
            return Optional.of(new PeerStatus(
                    reply.getNodeId(), reply.getRole(), reply.getEpoch(),
                    reply.getLastIssuedSeq(), reply.getLastAppliedSeq(), reply.getStatus()));
        } catch (StatusRuntimeException | IllegalArgumentException e) {
            log.debug("Peer {} ({}) GetStatus unavailable: {}", nodeId, target.get(), e.getMessage());
            return Optional.empty();
        } finally {
            if (channel != null) {
                try {
                    channel.shutdownNow().awaitTermination(1, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
