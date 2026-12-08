package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.EpochStarted;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Manual promote of a {@code READY} replica to {@code PRIMARY} with per-node epochs
 * ({@code epoch mod 4 == node ordinal}, docs/thiet-ke.md section 6 "Promote").
 */
@Service
public class PromoteService {
    private static final Logger log = LoggerFactory.getLogger(PromoteService.class);

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final EventCodec codec;
    private final EventApplier applier;
    private final PeerStatusClient peerStatusClient;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final StartupGate startupGate;

    public PromoteService(NodeProperties properties, NodeStateRepository nodeState, EventCodec codec,
                          EventApplier applier, PeerStatusClient peerStatusClient,
                          TransactionTemplate tx, Clock clock, ApplicationEventPublisher publisher,
                          StartupGate startupGate) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.codec = codec;
        this.applier = applier;
        this.peerStatusClient = peerStatusClient;
        this.tx = tx;
        this.clock = clock;
        this.publisher = publisher;
        this.startupGate = startupGate;
    }

    /**
     * Promotes this node if it is a {@code READY} {@code REPLICA} at {@code expectedEpoch}, startup check has
     * completed ({@link StartupGate}), no serving primary (decision 20) is reachable and no {@code READY}
     * {@code REPLICA} peer is ahead of this node.
     */
    public PromoteResult promote(long expectedEpoch) {
        startupGate.requireOpen();
        int targetMod = epochRemainderFor(properties.id());
        NodeState initial = nodeState.read();
        ensureCandidateEligible(initial, expectedEpoch);

        Map<String, PeerStatus> reachablePeers = fetchReachablePeers();
        long highestEpoch = initial.epoch();
        for (PeerStatus peer : reachablePeers.values()) {
            highestEpoch = Math.max(highestEpoch, peer.epoch());
        }
        for (PeerStatus peer : reachablePeers.values()) {
            if (isServingPrimary(peer, highestEpoch)) {
                throw new PromotePreconditionException("Serving primary " + peer.nodeId()
                        + " at epoch " + peer.epoch() + " is still reachable");
            }
            if (!isAhead(peer, initial)) {
                continue;
            }
            // Only a READY REPLICA can be promoted instead; an old PRIMARY that is not serving cannot.
            if (isPromotable(peer)) {
                throw new PromotePreconditionException("READY peer " + peer.nodeId() + " is ahead of this node: (epoch "
                        + peer.epoch() + ", applied " + peer.lastAppliedSeq() + ") > (epoch " + initial.epoch()
                        + ", applied " + initial.lastAppliedSeq() + "); promote that node instead");
            }
            log.warn("promote leaves out events of {} (role={}, status={}, epoch={}, applied={}): this node applied {}",
                    peer.nodeId(), peer.role(), peer.status(), peer.epoch(), peer.lastAppliedSeq(),
                    initial.lastAppliedSeq());
        }

        long newEpoch = nextEpochForNode(highestEpoch, targetMod);
        String s4SourceNodeId = selectS4Source(properties.id(), reachablePeers);

        PromoteResult result = tx.execute(status -> {
            NodeState locked = nodeState.lockForWrite();
            startupGate.requireOpen();
            ensureCandidateEligible(locked, expectedEpoch);
            if (newEpoch <= locked.epoch()) {
                throw new PromotePreconditionException("Computed epoch " + newEpoch
                        + " is no longer greater than current epoch " + locked.epoch());
            }
            nodeState.promoteToPrimary(newEpoch);
            IssuedSeq issued = nodeState.issueNextSeq();
            EventEnvelope epochStart = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(), null,
                    new EpochStarted(properties.id(), s4SourceNodeId));
            applier.apply(epochStart, clock.instant());
            publisher.publishEvent(new EventsCommitted(issued.seq()));
            return new PromoteResult(properties.id(), issued.epoch(), issued.seq(), s4SourceNodeId);
        });

        log.info("promoted node={} epoch={} start_seq={} s4_source={}",
                result.nodeId(), result.newEpoch(), result.startSeq(), result.s4SourceNodeId());
        return result;
    }

    /** A node that can still take writes: PRIMARY, READY and at the highest epoch that answered (decision 20). */
    static boolean isServingPrimary(PeerStatus peer, long highestEpoch) {
        return "PRIMARY".equals(peer.role()) && "READY".equals(peer.status()) && peer.epoch() >= highestEpoch;
    }

    /** A peer that would accept Promote itself: a READY REPLICA. */
    static boolean isPromotable(PeerStatus peer) {
        return "REPLICA".equals(peer.role()) && "READY".equals(peer.status());
    }

    private static boolean isAhead(PeerStatus peer, NodeState self) {
        return peer.epoch() > self.epoch()
                || (peer.epoch() == self.epoch() && peer.lastAppliedSeq() > self.lastAppliedSeq());
    }

    static long nextEpochForNode(long maxKnownEpoch, int targetMod) {
        long candidate = maxKnownEpoch + 1;
        long delta = (targetMod - (candidate % 4) + 4) % 4;
        return candidate + delta;
    }

    static int epochRemainderFor(String nodeId) {
        return switch (nodeId) {
            case "S1" -> 1;
            case "S2" -> 2;
            case "S3" -> 3;
            case "S4" -> 0;
            default -> throw new PromotePreconditionException("Unsupported node id for promote: " + nodeId);
        };
    }

    static String selectS4Source(String promotedNodeId, Map<String, PeerStatus> reachablePeers) {
        if ("S2".equals(promotedNodeId)) return "S2";
        if ("S4".equals(promotedNodeId)) return "S4";
        PeerStatus s2 = reachablePeers.get("S2");
        if (s2 != null && "READY".equals(s2.status())) {
            return "S2";
        }
        return promotedNodeId;
    }

    private static void ensureCandidateEligible(NodeState state, long expectedEpoch) {
        NodeUnavailableException.requireReady(state.status());
        if (!"REPLICA".equals(state.role())) {
            throw new PromotePreconditionException("Node is not a REPLICA (role=" + state.role() + ")");
        }
        if (state.epoch() != expectedEpoch) {
            throw new PromotePreconditionException(
                    "expected_epoch " + expectedEpoch + " does not match node epoch " + state.epoch());
        }
    }

    private Map<String, PeerStatus> fetchReachablePeers() {
        List<String> peerIds = ClusterProperties.CLUSTER_NODE_IDS.stream()
                .filter(id -> !id.equals(properties.id()))
                .toList();
        Map<String, Future<Optional<PeerStatus>>> futures = new LinkedHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String peerId : peerIds) {
                futures.put(peerId, executor.submit(() -> peerStatusClient.fetchStatus(peerId)));
            }
            Map<String, PeerStatus> reachable = new LinkedHashMap<>();
            for (var entry : futures.entrySet()) {
                // Future.get() on a finished future ignores the interrupt flag, so check it here: an
                // interrupted promote must not go on without knowing whether a serving primary answers.
                if (Thread.currentThread().isInterrupted()) {
                    throw new NodeUnavailableException("Interrupted while querying peers during promote");
                }
                try {
                    entry.getValue().get().ifPresent(peer -> reachable.put(entry.getKey(), peer));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new NodeUnavailableException("Interrupted while querying peer " + entry.getKey() + " during promote");
                } catch (ExecutionException e) {
                    throw new NodeUnavailableException("Failed querying peer " + entry.getKey()
                            + " during promote: " + e.getCause().getMessage());
                }
            }
            return reachable;
        }
    }

    public record PromoteResult(String nodeId, long newEpoch, long startSeq, String s4SourceNodeId) {
    }

    public static final class PromotePreconditionException extends RuntimeException {
        public PromotePreconditionException(String message) {
            super(message);
        }
    }
}
