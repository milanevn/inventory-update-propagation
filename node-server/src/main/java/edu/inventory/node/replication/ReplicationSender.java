package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.ApplyCode;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.RecoveryDataCleared;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicyRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Per-destination log shipper (docs/thiet-ke.md, section 4 "Giao nhận và retry" & "Tuyến lan
 * truyền", decisions 10, 12, 14, 15, 17).
 *
 * <p>Resolves active destinations from the current epoch's {@code epoch_history} row (or epoch-1
 * defaults), initialises cursors via {@code GetStatus} ({@code min(last_applied_seq, start_seq - 1)})
 * when becoming a source in a new epoch, enforces persistent exponential backoff in
 * {@code replication_progress}, rewinds cursors on {@code GAP_DETECTED} or rolled-back replicas
 * (T07, T27), pauses sending on {@code CONFLICT}, and on {@code STALE_EPOCH} publishes
 * {@link StaleEpochDetected} and backs off like a failed send. The handover runs once per epoch and
 * destination: after a restart it is skipped when the cursor already passed the epoch's
 * {@code start_seq}.
 */
@Service
public class ReplicationSender {
    private static final Logger log = LoggerFactory.getLogger(ReplicationSender.class);

    /** Limit of one {@code ApplyEvents} call on the S2 and S3 routes (decision 15); held here, not by the policy. */
    static final int MAX_EVENTS_PER_CALL = 100;
    /** Route whose call carries exactly one whole batch, which may exceed {@link #MAX_EVENTS_PER_CALL}. */
    static final String BATCH_ROUTE = "S4";
    /**
     * Candidates read per pass; larger than one call so policies see a whole S4 batch or S3 window.
     * Assumes one S4 batch (at most 100 business events) fits in it, i.e. fewer than 400 system events
     * sit between them. If a full read yields nothing to send, the sender logs a WARN instead of
     * stalling silently.
     */
    static final int FETCH_LIMIT = 500;
    /** Interval between idle / conflict-paused {@code GetStatus} probes (on {@link Clock}). */
    static final Duration STATUS_PROBE_INTERVAL = Duration.ofSeconds(5);

    private final NodeProperties nodeProperties;
    private final ClusterProperties clusterProperties;
    private final NodeStateRepository nodeState;
    private final ReplicationLogRepository logRepository;
    private final ReplicationProgressRepository progressRepository;
    private final ReplicationPolicyRegistry policies;
    private final ReplicationTransport transport;
    private final PeerStatusProbe statusProbe;
    private final RetryBackoff retryBackoff;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final StartupGate startupGate;

    private final ConcurrentHashMap<String, ReentrantLock> destinationLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> initializedEpochByDestination = new ConcurrentHashMap<>();
    private final Set<String> conflictPausedDestinations = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, Instant> lastProbeAtByDestination = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, EpochRoute> routeByEpoch = new ConcurrentHashMap<>();

    public ReplicationSender(NodeProperties nodeProperties, ClusterProperties clusterProperties,
                             NodeStateRepository nodeState, ReplicationLogRepository logRepository,
                             ReplicationProgressRepository progressRepository,
                             ReplicationPolicyRegistry policies, ReplicationTransport transport,
                             PeerStatusProbe statusProbe, RetryBackoff retryBackoff, Clock clock,
                             ApplicationEventPublisher publisher, StartupGate startupGate) {
        this.nodeProperties = nodeProperties;
        this.clusterProperties = clusterProperties;
        this.nodeState = nodeState;
        this.logRepository = logRepository;
        this.progressRepository = progressRepository;
        this.policies = policies;
        this.transport = transport;
        this.statusProbe = statusProbe;
        this.retryBackoff = retryBackoff;
        this.clock = clock;
        this.publisher = publisher;
        this.startupGate = startupGate;
    }

    /** Destinations this node currently ships to, read from the current {@code node_state}. */
    public List<String> activeDestinations() {
        return activeDestinations(nodeState.read());
    }

    /**
     * Destinations this node ships to according to the route table for {@code state.epoch()}
     * (docs/thiet-ke.md, section 4 "Tuyến lan truyền"). None while the startup check runs: a stored
     * {@code PRIMARY} may be stale until it has compared epochs with its peers (section 6 "Khởi động an toàn").
     */
    List<String> activeDestinations(NodeState state) {
        if (!startupGate.isOpen() || !"READY".equals(state.status())) {
            return List.of();
        }
        Optional<EpochRoute> routeOpt = resolveRoute(state.epoch());
        if (routeOpt.isEmpty()) {
            return List.of();
        }
        String self = nodeProperties.id().trim().toUpperCase(Locale.ROOT);
        String s4Source = routeOpt.get().s4SourceNodeId();
        Set<String> destinations = new TreeSet<>();
        if ("PRIMARY".equals(state.role())) {
            for (String peer : clusterProperties.peers().keySet()) {
                if (peer.equals(self)) {
                    continue;
                }
                if (BATCH_ROUTE.equals(peer) && !self.equals(s4Source)) {
                    continue;
                }
                destinations.add(peer);
            }
        }
        if (self.equals(s4Source) && !BATCH_ROUTE.equals(self)
                && clusterProperties.peers().containsKey(BATCH_ROUTE)) {
            destinations.add(BATCH_ROUTE);
        }
        return List.copyOf(destinations);
    }

    /**
     * Drains all currently eligible batches for {@code destinationNode}, honouring persistent retry
     * backoff, new-epoch cursor handover, gap rewind, conflict pause and stale-epoch detection.
     * Calls for one destination are serialised.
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

    /** Clears cached cursor/handover state after recovery cleared {@code replication_progress}. */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onRecoveryDataCleared(RecoveryDataCleared event) {
        resetRuntimeState();
    }

    /**
     * Test-only: clears in-memory handover, conflict-pause, probe and route state, because integration
     * tests reuse one Spring context (and thus this bean) across tests that reset the database.
     * Not called by production code.
     */
    void resetRuntimeState() {
        initializedEpochByDestination.clear();
        conflictPausedDestinations.clear();
        lastProbeAtByDestination.clear();
        routeByEpoch.clear();
    }

    private boolean drainLocked(String destination) {
        boolean advancedAny = false;
        boolean rewoundInPass = false;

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

            Instant now = clock.instant();
            ReplicationProgress progress = progressRepository.find(destination);
            if (!progress.isRetryDue(now)) {
                log.debug("node_id={} destination={} retry backoff active until={} retry_count={}",
                        nodeProperties.id(), destination, progress.nextRetryAt(), progress.retryCount());
                return advancedAny;
            }

            if (state.epoch() >= 2 && !Long.valueOf(state.epoch()).equals(initializedEpochByDestination.get(destination))) {
                Optional<ReplicationProgress> handedOver = handoverForNewEpoch(destination, state, progress, now);
                if (handedOver.isEmpty()) {
                    return advancedAny;
                }
                progress = handedOver.get();
            }

            if (conflictPausedDestinations.contains(destination)) {
                Optional<ReplicationProgress> resumed = probePausedConflict(destination, state, progress, now);
                if (resumed.isEmpty()) {
                    return advancedAny;
                }
                progress = resumed.get();
            }

            long cursor = progress.lastAckedSeq();
            if (cursor >= state.lastAppliedSeq()) {
                Optional<ReplicationProgress> rewound = probeIdlePeerForRollback(destination, state, progress, now);
                if (rewound.isEmpty()) {
                    return advancedAny;
                }
                progress = rewound.get();
                cursor = progress.lastAckedSeq();
            }

            List<CommittedEvent> candidates = logRepository.findAfterSeq(cursor, FETCH_LIMIT);
            if (candidates.isEmpty()) {
                return advancedAny;
            }
            List<CommittedEvent> selected = policy.get().selectBatch(cursor, candidates, now);
            if (selected.isEmpty()) {
                // A full page held only until events are due (S3) is normal; warn only when no amount
                // of waiting would release it, i.e. a batch does not fit in one read.
                if (candidates.size() == FETCH_LIMIT
                        && !PolicyHolds.heldOnlyByTime(policy.get(), cursor, candidates, now)) {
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
            UUID firstRequestId = batch.get(0).requestId();

            DeliveryReceipt receipt;
            try {
                receipt = transport.applyEvents(destination, state.epoch(), batch);
            } catch (ReplicationTransportException error) {
                recordRetryFailure(destination, progress, now, state.epoch(), firstSeq, maxSentSeq,
                        firstEventId, firstRequestId, error.statusCode(), error.getMessage());
                return advancedAny;
            }

            if (receipt.code().isAck()) {
                lastProbeAtByDestination.put(destination, now);
                long ackedSeq = Math.min(receipt.lastAppliedSeq(), maxSentSeq);
                if (ackedSeq > cursor) {
                    progressRepository.advanceAck(destination, ackedSeq);
                    advancedAny = true;
                    // desktop-ui (ReplicationLogParser) reads this line to show the replication; change both together.
                    log.info("node_id={} acked destination={} code={} epoch={} seq={}..{} event_id={} "
                                    + "request_id={} retry_count=0 last_acked_seq={}",
                            nodeProperties.id(), destination, receipt.code(), state.epoch(), firstSeq, maxSentSeq,
                            firstEventId, firstRequestId, ackedSeq);
                    continue;
                }
                log.warn("node_id={} ack did not advance cursor destination={} code={} epoch={} seq={}..{} "
                                + "event_id={} cursor={} receiver_last_applied_seq={}",
                        nodeProperties.id(), destination, receipt.code(), state.epoch(), firstSeq, maxSentSeq,
                        firstEventId, cursor, receipt.lastAppliedSeq());
                return advancedAny;
            }

            if (receipt.code() == ApplyCode.GAP_DETECTED) {
                lastProbeAtByDestination.put(destination, now);
                if (receipt.lastAppliedSeq() < cursor && !rewoundInPass) {
                    log.warn("node_id={} GAP_DETECTED destination={} epoch={} seq={}..{} event_id={} "
                                    + "cursor={} rewinding_to={}",
                            nodeProperties.id(), destination, state.epoch(), firstSeq, maxSentSeq, firstEventId,
                            cursor, receipt.lastAppliedSeq());
                    progressRepository.setCursor(destination, receipt.lastAppliedSeq());
                    rewoundInPass = true;
                    continue;
                }
                recordRetryFailure(destination, progress, now, state.epoch(), firstSeq, maxSentSeq,
                        firstEventId, firstRequestId, "GAP_DETECTED",
                        "GAP_DETECTED at cursor=" + cursor + " receiver_last_applied_seq=" + receipt.lastAppliedSeq());
                return advancedAny;
            }

            if (receipt.code() == ApplyCode.CONFLICT) {
                conflictPausedDestinations.add(destination);
                lastProbeAtByDestination.put(destination, now);
                String errorText = "CONFLICT: " + (receipt.message() == null ? "" : receipt.message());
                progressRepository.recordConflict(destination, errorText);
                log.error("node_id={} CONFLICT destination={} epoch={} seq={}..{} event_id={} request_id={} "
                                + "receiver_last_applied_seq={} message={}; pausing sends to destination",
                        nodeProperties.id(), destination, state.epoch(), firstSeq, maxSentSeq, firstEventId,
                        firstRequestId, receipt.lastAppliedSeq(), receipt.message());
                return advancedAny;
            }

            if (receipt.code() == ApplyCode.STALE_EPOCH) {
                // Stepping down is up to the StaleEpochDetected listener; until it does, back off like a
                // failed send so an old primary does not resend every wake-up.
                publisher.publishEvent(new StaleEpochDetected(receipt.receiverEpoch(), destination, "ApplyEvents"));
                recordRetryFailure(destination, progress, now, state.epoch(), firstSeq, maxSentSeq,
                        firstEventId, firstRequestId, "STALE_EPOCH",
                        "receiver_epoch=" + receipt.receiverEpoch() + " " + receipt.message());
                return advancedAny;
            }

            return advancedAny;
        }
    }

    /**
     * Queries {@code GetStatus} on {@code destination} when becoming its source in epoch {@code >= 2}
     * and sets its cursor to {@code min(last_applied_seq, start_seq - 1)} so it always receives
     * {@code EPOCH_START} (docs/thiet-ke.md, section 4 "Tuyến lan truyền").
     */
    private Optional<ReplicationProgress> handoverForNewEpoch(String destination, NodeState state,
                                                              ReplicationProgress progress, Instant now) {
        Optional<EpochRoute> routeOpt = resolveRoute(state.epoch());
        if (routeOpt.isEmpty()) {
            return Optional.empty();
        }
        EpochRoute route = routeOpt.get();
        if (progress.lastAckedSeq() >= route.startSeq()) {
            // The destination already acknowledged this epoch's EPOCH_START from this node, so the
            // handover happened before a restart; rewinding again would only resend the whole epoch.
            initializedEpochByDestination.put(destination, state.epoch());
            log.debug("node_id={} destination={} already handed over in epoch={} (last_acked_seq={} >= start_seq={})",
                    nodeProperties.id(), destination, state.epoch(), progress.lastAckedSeq(), route.startSeq());
            return Optional.of(progress);
        }
        PeerNodeStatus peer;
        try {
            peer = statusProbe.getStatus(destination);
        } catch (ReplicationTransportException error) {
            recordHandoverFailure(destination, progress, now, state.epoch(),
                    "GetStatus " + error.statusCode() + ": " + error.getMessage());
            return Optional.empty();
        }

        if (peer.epoch() > state.epoch()) {
            // Same as STALE_EPOCH from ApplyEvents: report it and back off, so this stale source
            // does not call GetStatus and publish again on every 500 ms poll until it steps down.
            publisher.publishEvent(new StaleEpochDetected(peer.epoch(), destination, "GetStatus"));
            recordHandoverFailure(destination, progress, now, state.epoch(),
                    "STALE_EPOCH: GetStatus peer_epoch=" + peer.epoch());
            return Optional.empty();
        }

        long initialCursor = Math.max(0L, Math.min(peer.lastAppliedSeq(), route.startSeq() - 1));
        ReplicationProgress updated = progressRepository.setCursor(destination, initialCursor);
        initializedEpochByDestination.put(destination, state.epoch());
        conflictPausedDestinations.remove(destination);
        lastProbeAtByDestination.put(destination, now);
        log.info("node_id={} source handover complete destination={} epoch={} start_seq={} "
                        + "peer_last_applied_seq={} initial_cursor={}",
                nodeProperties.id(), destination, state.epoch(), route.startSeq(), peer.lastAppliedSeq(), initialCursor);
        return Optional.of(updated);
    }

    /**
     * Keeps a conflict-paused destination paused while it is {@code QUARANTINED}/{@code RESTORING};
     * resumes automatically once {@code GetStatus} reports {@code READY} after replay (design section 6).
     */
    private Optional<ReplicationProgress> probePausedConflict(String destination, NodeState state,
                                                              ReplicationProgress progress, Instant now) {
        if (!isProbeDue(destination, now)) {
            return Optional.empty();
        }
        lastProbeAtByDestination.put(destination, now);
        PeerNodeStatus peer;
        try {
            peer = statusProbe.getStatus(destination);
        } catch (ReplicationTransportException error) {
            log.debug("node_id={} conflict-paused destination={} GetStatus unavailable ({})",
                    nodeProperties.id(), destination, error.statusCode());
            return Optional.empty();
        }
        if (peer.epoch() > state.epoch()) {
            publisher.publishEvent(new StaleEpochDetected(peer.epoch(), destination, "GetStatus"));
            return Optional.empty();
        }
        if (!"READY".equals(peer.status())) {
            log.debug("node_id={} destination={} still {} after CONFLICT; keeping sends paused",
                    nodeProperties.id(), destination, peer.status());
            return Optional.empty();
        }
        conflictPausedDestinations.remove(destination);
        ReplicationProgress updated = progressRepository.setCursor(destination, peer.lastAppliedSeq());
        log.info("node_id={} destination={} recovered to READY after CONFLICT; resuming from cursor={}",
                nodeProperties.id(), destination, updated.lastAckedSeq());
        return Optional.of(updated);
    }

    /**
     * When idle ({@code cursor >= last_applied_seq > 0}), periodically probes {@code GetStatus} to
     * catch a replica whose database was restored to an earlier seq (T27) even without new writes.
     */
    private Optional<ReplicationProgress> probeIdlePeerForRollback(String destination, NodeState state,
                                                                   ReplicationProgress progress, Instant now) {
        long cursor = progress.lastAckedSeq();
        if (cursor <= 0) {
            return Optional.empty();
        }
        if (lastProbeAtByDestination.putIfAbsent(destination, now) == null || !isProbeDue(destination, now)) {
            return Optional.empty();
        }
        lastProbeAtByDestination.put(destination, now);
        PeerNodeStatus peer;
        try {
            peer = statusProbe.getStatus(destination);
        } catch (ReplicationTransportException error) {
            log.debug("node_id={} idle probe destination={} unavailable ({})",
                    nodeProperties.id(), destination, error.statusCode());
            return Optional.empty();
        }
        if (peer.epoch() > state.epoch()) {
            log.warn("node_id={} idle probe saw newer epoch on destination={} epoch={} peer_epoch={}",
                    nodeProperties.id(), destination, state.epoch(), peer.epoch());
            publisher.publishEvent(new StaleEpochDetected(peer.epoch(), destination, "GetStatus"));
            return Optional.empty();
        }
        if ("READY".equals(peer.status()) && peer.lastAppliedSeq() < cursor) {
            log.warn("node_id={} idle probe detected rolled-back replica destination={} epoch={} "
                            + "cursor={} peer_last_applied_seq={}; rewinding",
                    nodeProperties.id(), destination, state.epoch(), cursor, peer.lastAppliedSeq());
            return Optional.of(progressRepository.setCursor(destination, peer.lastAppliedSeq()));
        }
        return Optional.empty();
    }

    private void recordRetryFailure(String destination, ReplicationProgress progress, Instant now,
                                    long epoch, long firstSeq, long maxSentSeq, UUID firstEventId,
                                    UUID firstRequestId, String statusCode, String message) {
        int nextRetryCount = progress.retryCount() + 1;
        Instant nextRetryAt = now.plus(retryBackoff.delayForAttempt(nextRetryCount));
        String errorSummary = statusCode + (message == null || message.isBlank() ? "" : ": " + message);
        progressRepository.recordFailure(destination, nextRetryCount, nextRetryAt, errorSummary);
        log.warn("node_id={} send failed destination={} epoch={} seq={}..{} event_id={} request_id={} "
                        + "retry_count={} next_retry_at={} status={} message={}",
                nodeProperties.id(), destination, epoch, firstSeq, maxSentSeq, firstEventId, firstRequestId,
                nextRetryCount, nextRetryAt, statusCode, message);
    }

    private void recordHandoverFailure(String destination, ReplicationProgress progress, Instant now,
                                       long epoch, String errorSummary) {
        int nextRetryCount = progress.retryCount() + 1;
        Instant nextRetryAt = now.plus(retryBackoff.delayForAttempt(nextRetryCount));
        progressRepository.recordFailure(destination, nextRetryCount, nextRetryAt, errorSummary);
        log.warn("node_id={} handover failed destination={} epoch={} retry_count={} next_retry_at={} error={}",
                nodeProperties.id(), destination, epoch, nextRetryCount, nextRetryAt, errorSummary);
    }

    /**
     * Route of {@code epoch}: built-in for epoch 1, otherwise its {@code epoch_history} row. A row
     * never changes once written, so found routes are cached; a missing one is read again next time.
     */
    private Optional<EpochRoute> resolveRoute(long epoch) {
        if (epoch == 1L) {
            return Optional.of(EpochRoute.EPOCH_ONE);
        }
        EpochRoute cached = routeByEpoch.get(epoch);
        if (cached != null) {
            return Optional.of(cached);
        }
        Optional<EpochRoute> stored = logRepository.findEpochRoute(epoch);
        stored.ifPresent(route -> routeByEpoch.put(epoch, route));
        return stored;
    }

    private boolean isProbeDue(String destination, Instant now) {
        Instant lastProbe = lastProbeAtByDestination.get(destination);
        return lastProbe == null || !now.isBefore(lastProbe.plus(STATUS_PROBE_INTERVAL));
    }

    private ReentrantLock lockFor(String destination) {
        return destinationLocks.computeIfAbsent(destination, ignored -> new ReentrantLock());
    }
}
