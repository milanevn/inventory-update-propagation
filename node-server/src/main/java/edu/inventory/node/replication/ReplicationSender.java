package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicyRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Per-destination log shipper (docs/thiet-ke.md, section 4 "Giao nhận và retry", decisions 12 and 17).
 *
 * <p>Reads committed events after each destination's {@code replication_progress.last_acked_seq},
 * asks the destination's {@link ReplicationPolicy} (looked up in {@link ReplicationPolicyRegistry};
 * a destination without a policy is not shipped to) for the eligible contiguous prefix, cuts it to
 * {@value #MAX_EVENTS_PER_CALL} events on the S2/S3 routes (the S4 route ships one whole batch),
 * ships it via {@link ReplicationTransport}, and advances the cursor cumulatively by
 * {@code min(reply.lastAppliedSeq, maxSentSeq)} only on {@code APPLIED} or {@code DUPLICATE}.
 * Persistent backoff, gap cursor rewind, conflict pause, stale-epoch step-down and post-promote
 * route selection belong to TV2-03.
 */
@Service
public class ReplicationSender {
    private static final Logger log = LoggerFactory.getLogger(ReplicationSender.class);

    /** Limit of one {@code ApplyEvents} call on the S2 and S3 routes (decision 15); held here, not by the policy. */
    static final int MAX_EVENTS_PER_CALL = 100;
    /** Route whose call carries exactly one whole batch, which may exceed {@link #MAX_EVENTS_PER_CALL}. */
    static final String BATCH_ROUTE = "S4";
    /** Source of {@link #BATCH_ROUTE} in epoch 1 (docs/thiet-ke.md, section 4 "Tuyen lan truyen"). */
    static final String BATCH_ROUTE_SOURCE = "S2";
    /**
     * Candidates read per pass; larger than one call so policies see a whole S4 batch or S3 window.
     * Assumes one S4 batch (at most 100 business events) fits in it, i.e. fewer than 400 system events
     * sit between them. If a full read yields nothing to send, the sender logs a WARN instead of
     * stalling silently.
     */
    static final int FETCH_LIMIT = 500;

    private final NodeProperties nodeProperties;
    private final ClusterProperties clusterProperties;
    private final NodeStateRepository nodeState;
    private final ReplicationLogRepository logRepository;
    private final ReplicationProgressRepository progressRepository;
    private final ReplicationPolicyRegistry policies;
    private final ReplicationTransport transport;
    private final Clock clock;
    private final ConcurrentHashMap<String, ReentrantLock> destinationLocks = new ConcurrentHashMap<>();

    public ReplicationSender(NodeProperties nodeProperties, ClusterProperties clusterProperties,
                             NodeStateRepository nodeState, ReplicationLogRepository logRepository,
                             ReplicationProgressRepository progressRepository,
                             ReplicationPolicyRegistry policies, ReplicationTransport transport,
                             Clock clock) {
        this.nodeProperties = nodeProperties;
        this.clusterProperties = clusterProperties;
        this.nodeState = nodeState;
        this.logRepository = logRepository;
        this.progressRepository = progressRepository;
        this.policies = policies;
        this.transport = transport;
        this.clock = clock;
    }

    /** Destinations this node currently ships to, read from the current {@code node_state}. */
    public List<String> activeDestinations() {
        return activeDestinations(nodeState.read());
    }

    /**
     * Destinations this node ships to under the epoch-1 routes (docs/thiet-ke.md, section 4
     * "Tuyen lan truyen"): a {@code READY} primary ships to every other configured peer except
     * {@code S4}, whose source is {@code S2}; a {@code READY} {@code S2} ships to {@code S4}.
     * Choosing destinations and setting cursors after a promote belong to TV2-03.
     */
    List<String> activeDestinations(NodeState state) {
        if (!"READY".equals(state.status())) {
            return List.of();
        }
        String self = nodeProperties.id().trim().toUpperCase(Locale.ROOT);
        List<String> destinations = new ArrayList<>();
        if ("PRIMARY".equals(state.role())) {
            for (String peer : new TreeSet<>(clusterProperties.peers().keySet())) {
                if (!peer.equals(self) && !peer.equals(BATCH_ROUTE)) {
                    destinations.add(peer);
                }
            }
        }
        if (BATCH_ROUTE_SOURCE.equals(self) && clusterProperties.peers().containsKey(BATCH_ROUTE)) {
            destinations.add(BATCH_ROUTE);
        }
        return List.copyOf(destinations);
    }

    /**
     * Drains all currently eligible batches for {@code destinationNode}, stopping on empty batch,
     * non-ACK reply or transport failure. Calls for one destination are serialised.
     *
     * @return {@code true} if at least one ACK advanced the cursor
     */
    public boolean dispatchDestination(String destinationNode) {
        String destination = destinationNode.trim().toUpperCase(Locale.ROOT);
        ReentrantLock lock = lockFor(destination);
        lock.lock();
        try {
            return drainLocked(destination);
        } finally {
            lock.unlock();
        }
    }

    private boolean drainLocked(String destination) {
        boolean advancedAny = false;
        while (true) {
            NodeState state = nodeState.read();
            if (!activeDestinations(state).contains(destination)) {
                return advancedAny;
            }
            Optional<ReplicationPolicy> policy = policies.getPolicyForDestination(destination);
            if (policy.isEmpty()) {
                log.debug("node_id={} no replication policy for destination={}; not sending",
                        nodeProperties.id(), destination);
                return advancedAny;
            }
            long cursor = progressRepository.findLastAckedSeq(destination);
            if (cursor >= state.lastAppliedSeq()) {
                return advancedAny;
            }
            List<CommittedEvent> candidates = logRepository.findAfterSeq(cursor, FETCH_LIMIT);
            if (candidates.isEmpty()) {
                return advancedAny;
            }
            List<CommittedEvent> selected = policy.get().selectBatch(cursor, candidates, clock.instant());
            if (selected.isEmpty()) {
                if (candidates.size() == FETCH_LIMIT) {
                    log.warn("node_id={} policy selected nothing from {} candidates for destination={} after cursor={}; "
                                    + "a batch may not fit in one read", nodeProperties.id(), FETCH_LIMIT, destination, cursor);
                }
                return advancedAny;
            }
            List<EventEnvelope> batch = selected.stream().map(CommittedEvent::envelope).toList();
            if (batch.get(0).seq() != cursor + 1) {
                log.error("node_id={} policy returned seq={} but cursor of destination={} is {}; not sending",
                        nodeProperties.id(), batch.get(0).seq(), destination, cursor);
                return advancedAny;
            }
            if (!BATCH_ROUTE.equals(destination) && batch.size() > MAX_EVENTS_PER_CALL) {
                batch = batch.subList(0, MAX_EVENTS_PER_CALL);
            }

            long firstSeq = batch.get(0).seq();
            long maxSentSeq = batch.get(batch.size() - 1).seq();
            UUID firstEventId = batch.get(0).eventId();

            DeliveryReceipt receipt;
            try {
                receipt = transport.applyEvents(destination, state.epoch(), batch);
            } catch (ReplicationTransportException error) {
                log.warn("node_id={} send failed destination={} epoch={} seq={}..{} event_id={} status={} message={}",
                        nodeProperties.id(), destination, state.epoch(), firstSeq, maxSentSeq, firstEventId,
                        error.statusCode(), error.getMessage());
                return advancedAny;
            }

            if (receipt.code().isAck()) {
                long ackedSeq = Math.min(receipt.lastAppliedSeq(), maxSentSeq);
                if (ackedSeq > cursor) {
                    progressRepository.advanceAck(destination, ackedSeq);
                    advancedAny = true;
                    log.info("node_id={} acked destination={} code={} epoch={} seq={}..{} event_id={} last_acked_seq={}",
                            nodeProperties.id(), destination, receipt.code(), state.epoch(), firstSeq, maxSentSeq,
                            firstEventId, ackedSeq);
                } else {
                    log.warn("node_id={} ack did not advance cursor destination={} code={} epoch={} seq={}..{} "
                                    + "event_id={} cursor={} receiver_last_applied_seq={}",
                            nodeProperties.id(), destination, receipt.code(), state.epoch(), firstSeq, maxSentSeq,
                            firstEventId, cursor, receipt.lastAppliedSeq());
                    return advancedAny;
                }
            } else {
                log.warn("node_id={} non-ACK destination={} code={} epoch={} receiver_epoch={} seq={}..{} "
                                + "event_id={} receiver_last_applied_seq={} message={}",
                        nodeProperties.id(), destination, receipt.code(), state.epoch(), receipt.receiverEpoch(),
                        firstSeq, maxSentSeq, firstEventId, receipt.lastAppliedSeq(), receipt.message());
                return advancedAny;
            }
        }
    }

    private ReentrantLock lockFor(String destination) {
        return destinationLocks.computeIfAbsent(destination, ignored -> new ReentrantLock());
    }

}
