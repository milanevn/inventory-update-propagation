package edu.inventory.node.replication;

import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.ClusterProperties.PeerAddress;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventCodec;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * gRPC implementation of {@link ReplicationTransport} (docs/thiet-ke.md, sections 4 and 5).
 * Reads peer endpoints from {@link ClusterProperties} ({@code PEER_S1..PEER_S4}), enforces the
 * 5-second {@code ApplyEvents} deadline, and reuses one {@link ManagedChannel} per peer until
 * shutdown.
 */
@Component
public class GrpcReplicationTransport implements ReplicationTransport, PeerStatusProbe, DisposableBean {
    private static final Logger log = LoggerFactory.getLogger(GrpcReplicationTransport.class);

    static final Duration APPLY_DEADLINE = Duration.ofSeconds(5);
    static final Duration STATUS_DEADLINE = Duration.ofSeconds(3);

    private final NodeProperties nodeProperties;
    private final ClusterProperties clusterProperties;
    private final EventCodec codec;
    private final ConcurrentHashMap<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    public GrpcReplicationTransport(NodeProperties nodeProperties, ClusterProperties clusterProperties,
                                    EventCodec codec) {
        this.nodeProperties = nodeProperties;
        this.clusterProperties = clusterProperties;
        this.codec = codec;
    }

    @Override
    public DeliveryReceipt applyEvents(String destinationNode, long senderEpoch,
                                       List<EventEnvelope> contiguousEvents) {
        String destination = normaliseDestination(destinationNode);
        validateSendArguments(senderEpoch, contiguousEvents);

        EventBatch.Builder batch = EventBatch.newBuilder()
                .setSourceNodeId(nodeProperties.id())
                .setDestinationNodeId(destination)
                .setEpoch(senderEpoch);
        for (EventEnvelope event : contiguousEvents) {
            batch.addEvents(codec.toReplicationEvent(event));
        }

        try {
            ApplyReply reply = ReplicationServiceGrpc.newBlockingStub(readyChannelFor(destination))
                    .withDeadlineAfter(APPLY_DEADLINE.toMillis(), TimeUnit.MILLISECONDS)
                    .applyEvents(batch.build());
            return toReceipt(destination, reply);
        } catch (StatusRuntimeException error) {
            if (error.getStatus().getCode() == Status.Code.UNAVAILABLE) {
                resetConnectBackoff(destination);
            }
            String code = error.getStatus().getCode().name();
            throw new ReplicationTransportException(destination, code,
                    "ApplyEvents to " + destination + " failed with " + code
                            + (error.getStatus().getDescription() == null
                            ? ""
                            : ": " + error.getStatus().getDescription()),
                    error);
        }
    }

    @Override
    public PeerNodeStatus getStatus(String destinationNode) {
        String destination = normaliseDestination(destinationNode);
        try {
            NodeStatusReply reply = NodeServiceGrpc.newBlockingStub(readyChannelFor(destination))
                    .withDeadlineAfter(STATUS_DEADLINE.toMillis(), TimeUnit.MILLISECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance());
            return toPeerStatus(destination, reply);
        } catch (StatusRuntimeException error) {
            if (error.getStatus().getCode() == Status.Code.UNAVAILABLE) {
                resetConnectBackoff(destination);
            }
            String code = error.getStatus().getCode().name();
            throw new ReplicationTransportException(destination, code,
                    "GetStatus to " + destination + " failed with " + code
                            + (error.getStatus().getDescription() == null
                            ? ""
                            : ": " + error.getStatus().getDescription()),
                    error);
        }
    }

    static PeerNodeStatus toPeerStatus(String destination, NodeStatusReply reply) {
        if (reply.getNodeId().isBlank() || reply.getEpoch() < 1
                || reply.getLastIssuedSeq() < 0 || reply.getLastAppliedSeq() < 0
                || reply.getStatus().isBlank()) {
            throw new ReplicationTransportException(destination, "INVALID_REPLY",
                    "GetStatus to " + destination + " returned an invalid reply: node_id=" + reply.getNodeId()
                            + " epoch=" + reply.getEpoch() + " last_applied_seq=" + reply.getLastAppliedSeq()
                            + " status=" + reply.getStatus(),
                    null);
        }
        return new PeerNodeStatus(reply.getNodeId(), reply.getRole(), reply.getEpoch(),
                reply.getLastIssuedSeq(), reply.getLastAppliedSeq(), reply.getStatus());
    }

    private ManagedChannel readyChannelFor(String destination) {
        ManagedChannel channel = channelFor(destination);
        if (channel.getState(false) == ConnectivityState.TRANSIENT_FAILURE) {
            CountDownLatch leavingFailure = new CountDownLatch(1);
            channel.notifyWhenStateChanged(ConnectivityState.TRANSIENT_FAILURE, leavingFailure::countDown);
            channel.resetConnectBackoff();
            try {
                leavingFailure.await(100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return channel;
    }

    private ManagedChannel channelFor(String destination) {
        return channels.computeIfAbsent(destination, id -> {
            PeerAddress address = clusterProperties.peerAddress(id);
            log.debug("node_id={} opening gRPC replication channel to {} ({}:{})",
                    nodeProperties.id(), id, address.host(), address.port());
            return ManagedChannelBuilder.forAddress(address.host(), address.port())
                    .usePlaintext()
                    .build();
        });
    }

    /**
     * A channel whose peer went down waits on gRPC's own reconnect backoff (growing up to about
     * 120 s), failing every call fast with {@code UNAVAILABLE} meanwhile. Resetting it makes the
     * channel reconnect now, so only the worker decides the retry pace and a peer that comes back
     * is reached on the next send (docs/thiet-ke.md, section 4 "Giao nhận và retry").
     */
    private void resetConnectBackoff(String destination) {
        ManagedChannel channel = channels.get(destination);
        if (channel != null) {
            channel.resetConnectBackoff();
        }
    }

    @Override
    public void destroy() {
        for (ManagedChannel channel : channels.values()) {
            channel.shutdown();
        }
        for (ManagedChannel channel : channels.values()) {
            try {
                if (!channel.awaitTermination(2, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
    }

    /**
     * Test-only: redirects {@code destinationNode}'s channel to {@code host:port} (for example
     * {@code localhost:1} to simulate an asymmetric network partition between running nodes in
     * {@code NodeCluster}, or back to the peer's real port to heal the partition).
     */
    void overridePeerChannelForTest(String destinationNode, String host, int port) {
        String destination = normaliseDestination(destinationNode);
        ManagedChannel replacement = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        ManagedChannel previous = channels.put(destination, replacement);
        if (previous != null) {
            previous.shutdownNow();
        }
    }

    private static String normaliseDestination(String destinationNode) {
        if (destinationNode == null || destinationNode.isBlank()) {
            throw new IllegalArgumentException("destinationNode is required");
        }
        return destinationNode.trim().toUpperCase(Locale.ROOT);
    }

    private static void validateSendArguments(long senderEpoch, List<EventEnvelope> events) {
        if (senderEpoch < 1) {
            throw new IllegalArgumentException("senderEpoch must be >= 1: " + senderEpoch);
        }
        if (events == null || events.isEmpty()) {
            throw new IllegalArgumentException("contiguousEvents must not be empty");
        }
        long previousSeq = -1;
        for (int i = 0; i < events.size(); i++) {
            EventEnvelope event = events.get(i);
            if (event == null) {
                throw new IllegalArgumentException("Event at index " + i + " is null");
            }
            if (i > 0 && event.seq() != previousSeq + 1) {
                throw new IllegalArgumentException("Events must have contiguous ascending seq: "
                        + previousSeq + " -> " + event.seq());
            }
            previousSeq = event.seq();
        }
    }

    /**
     * Converts a reply into a receipt. A reply that is not a valid answer (unknown or unspecified
     * {@code ApplyCode}, {@code epoch < 1}, negative {@code last_applied_seq}) is treated as a failed
     * send, so the cursor stays where it is and the sender's normal failure path applies.
     */
    static DeliveryReceipt toReceipt(String destination, ApplyReply reply) {
        ApplyCode code = fromProtoCode(reply.getResult());
        if (code == null || reply.getEpoch() < 1 || reply.getLastAppliedSeq() < 0) {
            throw new ReplicationTransportException(destination, "INVALID_REPLY",
                    "ApplyEvents to " + destination + " returned an invalid reply: result=" + reply.getResult()
                            + " epoch=" + reply.getEpoch() + " last_applied_seq=" + reply.getLastAppliedSeq(),
                    null);
        }
        return new DeliveryReceipt(code, reply.getEpoch(), reply.getLastAppliedSeq(), reply.getMessage());
    }

    /** Returns {@code null} for {@code APPLY_CODE_UNSPECIFIED} and unknown values. */
    private static ApplyCode fromProtoCode(edu.inventory.contracts.v1.ApplyCode code) {
        return switch (code) {
            case APPLIED -> ApplyCode.APPLIED;
            case DUPLICATE -> ApplyCode.DUPLICATE;
            case GAP_DETECTED -> ApplyCode.GAP_DETECTED;
            case STALE_EPOCH -> ApplyCode.STALE_EPOCH;
            case CONFLICT -> ApplyCode.CONFLICT;
            default -> null;
        };
    }
}
