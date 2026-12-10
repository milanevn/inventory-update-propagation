package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.RecoveryDataCleared;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.replication.ReplicationFetchService;
import edu.inventory.node.replication.ReplicationTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Automatic replica recovery via {@code FetchEvents} replay (docs/thiet-ke.md, section 6
 * "Phục hồi dữ liệu", decision 16):
 * <ul>
 *   <li>A replica starting at {@code last_applied_seq = 0} enters {@code RESTORING} before serving
 *       reads or replication and catches up before becoming {@code READY}.</li>
 *   <li>A {@code QUARANTINED} replica waits until a serving {@code PRIMARY} ({@code READY},
 *       {@code epoch >= node.epoch}) answers {@code GetStatus}, then clears its tables and sets
 *       {@code status = RESTORING} in a single transaction.</li>
 *   <li>Each {@code FetchEvents} page commits atomically via {@link EventApplier}; interruption
 *       resumes from {@code last_applied_seq + 1} on restart without clearing again.</li>
 *   <li>Transitions back to {@code READY} only after the invariant check passes; failure quarantines
 *       the node again.</li>
 * </ul>
 */
@Service
public class ReplayService {
    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    static final int FETCH_LIMIT = ReplicationFetchService.MAX_LIMIT;

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final RecoveryRepository recoveryRepository;
    private final OldPrimaryRecoveryService oldPrimaryRecoveryService;
    private final EventApplier applier;
    private final InvariantRepository invariantRepository;
    private final PeerStatusClient peerStatusClient;
    private final ReplayFetchClient fetchClient;
    private final StartupGate startupGate;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final TransactionTemplate tx;

    public ReplayService(NodeProperties properties,
                         NodeStateRepository nodeState,
                         RecoveryRepository recoveryRepository,
                         OldPrimaryRecoveryService oldPrimaryRecoveryService,
                         EventApplier applier,
                         InvariantRepository invariantRepository,
                         PeerStatusClient peerStatusClient,
                         ReplayFetchClient fetchClient,
                         StartupGate startupGate,
                         Clock clock,
                         ApplicationEventPublisher publisher,
                         PlatformTransactionManager transactionManager) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.recoveryRepository = recoveryRepository;
        this.oldPrimaryRecoveryService = oldPrimaryRecoveryService;
        this.applier = applier;
        this.invariantRepository = invariantRepository;
        this.peerStatusClient = peerStatusClient;
        this.fetchClient = fetchClient;
        this.startupGate = startupGate;
        this.clock = clock;
        this.publisher = publisher;
        this.tx = new TransactionTemplate(transactionManager);
    }

    /**
     * Marks a {@code REPLICA} starting with {@code last_applied_seq = 0} as {@code RESTORING}
     * before gRPC opens, so {@code GetStatus} reports {@code RESTORING} immediately and reads/events
     * are refused until replay finishes (decision 16).
     */
    public void prepareStartupReplica() {
        tx.executeWithoutResult(status -> {
            NodeState locked = nodeState.lockForWrite();
            if ("REPLICA".equals(locked.role()) && "READY".equals(locked.status()) && locked.lastAppliedSeq() == 0) {
                recoveryRepository.clearAllDataForReplay();
                nodeState.resetForReplay();
                publisher.publishEvent(new RecoveryDataCleared());
                log.info("node_id={} replica started with last_applied_seq=0; cleared tables and marked RESTORING",
                        properties.id());
            }
        });
    }

    /**
     * Runs one recovery pass when the startup gate is open and this node is a {@code QUARANTINED}
     * or {@code RESTORING} replica.
     *
     * @return {@code true} if replay completed and the node returned to {@code READY} in this pass
     */
    public boolean recoverOnce() {
        if (!startupGate.isOpen()) {
            return false;
        }
        NodeState state = nodeState.read();
        if (!"REPLICA".equals(state.role())) {
            return false;
        }

        if ("QUARANTINED".equals(state.status())) {
            Optional<PeerStatus> primary = findServingPrimary(state.epoch());
            if (primary.isEmpty()) {
                return false;
            }
            if (state.lastIssuedSeq() > 0) {
                if (primary.get().epoch() <= state.epoch()) {
                    return false;
                }
                if (oldPrimaryRecoveryService.prepareForReplay(state, primary.get()).isEmpty()) {
                    return false;
                }
            } else if (!beginRecoveryFromQuarantined()) {
                return false;
            }
            return replayUntilCaughtUp(primary.get());
        }

        if ("RESTORING".equals(state.status())) {
            Optional<PeerStatus> primary = findServingPrimary(state.epoch());
            if (primary.isEmpty()) {
                return false;
            }
            return replayUntilCaughtUp(primary.get());
        }

        return false;
    }

    private boolean beginRecoveryFromQuarantined() {
        return Boolean.TRUE.equals(tx.execute(status -> {
            if (!startupGate.isOpen()) {
                return false;
            }
            NodeState locked = nodeState.lockForWrite();
            if (!"REPLICA".equals(locked.role()) || !"QUARANTINED".equals(locked.status())
                    || locked.lastIssuedSeq() > 0) {
                return false;
            }
            recoveryRepository.clearAllDataForReplay();
            nodeState.resetForReplay();
            publisher.publishEvent(new RecoveryDataCleared());
            log.info("node_id={} quarantined replica transitioned QUARANTINED -> RESTORING (epoch={} last_applied_seq=0)",
                    properties.id(), locked.epoch());
            return true;
        }));
    }

    private boolean replayUntilCaughtUp(PeerStatus primary) {
        while (true) {
            if (!startupGate.isOpen()) {
                return false;
            }
            NodeState current = nodeState.read();
            if (!"REPLICA".equals(current.role()) || !"RESTORING".equals(current.status())) {
                return false;
            }
            long afterSeq = current.lastAppliedSeq();
            long requestEpoch = Math.max(current.epoch(), primary.epoch());

            FetchBatch batch;
            try {
                batch = fetchClient.fetchEvents(primary.nodeId(), properties.id(), requestEpoch, afterSeq, FETCH_LIMIT);
            } catch (ReplicationTransportException | IllegalArgumentException error) {
                log.warn("node_id={} replay FetchEvents from primary={} after_seq={} failed: {}",
                        properties.id(), primary.nodeId(), afterSeq, error.getMessage());
                return false;
            }

            if (!batch.events().isEmpty()) {
                ApplyPageOutcome outcome = applyReplayPage(afterSeq, batch.events());
                if (outcome == ApplyPageOutcome.ABORT) {
                    return false;
                }
                if (outcome == ApplyPageOutcome.STALE_CURSOR) {
                    continue;
                }
                EventEnvelope first = batch.events().get(0);
                EventEnvelope last = batch.events().get(batch.events().size() - 1);
                log.info("node_id={} replay applied source={} seq={}..{} event_id={} high_watermark_seq={}",
                        properties.id(), primary.nodeId(), first.seq(), last.seq(), first.eventId(),
                        batch.highWatermarkSeq());
            }

            long currentSeq = batch.events().isEmpty()
                    ? afterSeq
                    : batch.events().get(batch.events().size() - 1).seq();
            if (currentSeq >= batch.highWatermarkSeq()) {
                return finishRecovery(primary.epoch());
            }
            if (batch.events().isEmpty()) {
                // Defensive guard against a spinning loop if a peer reports a higher watermark with an empty batch.
                return false;
            }
        }
    }

    private ApplyPageOutcome applyReplayPage(long expectedAfterSeq, List<EventEnvelope> events) {
        try {
            return Objects.requireNonNull(tx.execute(status -> {
                if (!startupGate.isOpen()) {
                    return ApplyPageOutcome.ABORT;
                }
                NodeState locked = nodeState.lockForWrite();
                if (!"REPLICA".equals(locked.role()) || !"RESTORING".equals(locked.status())) {
                    return ApplyPageOutcome.ABORT;
                }
                if (locked.lastAppliedSeq() != expectedAfterSeq) {
                    return ApplyPageOutcome.STALE_CURSOR;
                }
                long maxEpoch = locked.epoch();
                long expectedSeq = expectedAfterSeq + 1;
                for (EventEnvelope event : events) {
                    if (event.seq() != expectedSeq) {
                        throw new IllegalStateException("Non-contiguous seq during replay: expected "
                                + expectedSeq + ", got " + event.seq());
                    }
                    applier.apply(event, clock.instant());
                    nodeState.markApplied(event.seq());
                    if (event.epoch() > maxEpoch) {
                        maxEpoch = event.epoch();
                    }
                    expectedSeq++;
                }
                if (maxEpoch > locked.epoch()) {
                    nodeState.advanceEpoch(maxEpoch);
                }
                return ApplyPageOutcome.APPLIED;
            }));
        } catch (IllegalStateException | DuplicateKeyException divergence) {
            log.error("node_id={} replay failed applying seq={}..{} event_id={}: {}; marking QUARANTINED",
                    properties.id(), events.get(0).seq(), events.get(events.size() - 1).seq(),
                    events.get(0).eventId(), divergence.getMessage(), divergence);
            quarantineIfStillRestoring();
            return ApplyPageOutcome.ABORT;
        }
    }

    private boolean finishRecovery(long primaryEpoch) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            if (!startupGate.isOpen()) {
                return false;
            }
            NodeState locked = nodeState.lockForWrite();
            if (!"REPLICA".equals(locked.role()) || !"RESTORING".equals(locked.status())) {
                return false;
            }
            List<InvariantViolation> violations = invariantRepository.findViolations();
            if (!violations.isEmpty()) {
                nodeState.markQuarantined();
                log.error("node_id={} recovery invariant check failed after replay; marked QUARANTINED violations={}",
                        properties.id(), violations);
                return false;
            }
            long finalEpoch = locked.epoch();
            if (primaryEpoch > finalEpoch) {
                nodeState.advanceEpoch(primaryEpoch);
                finalEpoch = primaryEpoch;
            }
            nodeState.markReadyFromRestoring();
            if (locked.lastAppliedSeq() > 0) {
                publisher.publishEvent(new EventsCommitted(locked.lastAppliedSeq()));
            }
            log.info("node_id={} recovery completed RESTORING -> READY epoch={} last_applied_seq={}",
                    properties.id(), finalEpoch, locked.lastAppliedSeq());
            return true;
        }));
    }

    private void quarantineIfStillRestoring() {
        tx.executeWithoutResult(status -> {
            NodeState locked = nodeState.lockForWrite();
            if ("REPLICA".equals(locked.role()) && "RESTORING".equals(locked.status())) {
                nodeState.markQuarantined();
            }
        });
    }

    Optional<PeerStatus> findServingPrimary(long selfEpoch) {
        List<String> peerIds = ClusterProperties.CLUSTER_NODE_IDS.stream()
                .filter(id -> !id.equalsIgnoreCase(properties.id()))
                .toList();
        Map<String, Future<Optional<PeerStatus>>> futures = new LinkedHashMap<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String peerId : peerIds) {
                futures.put(peerId, executor.submit(() -> peerStatusClient.fetchStatus(peerId)));
            }
            PeerStatus best = null;
            for (var entry : futures.entrySet()) {
                try {
                    Optional<PeerStatus> statusOpt = entry.getValue().get();
                    if (statusOpt.isEmpty()) {
                        continue;
                    }
                    PeerStatus peer = statusOpt.get();
                    if ("PRIMARY".equals(peer.role()) && "READY".equals(peer.status()) && peer.epoch() >= selfEpoch) {
                        if (best == null || peer.epoch() > best.epoch()) {
                            best = peer;
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.debug("node_id={} interrupted while searching for primary", properties.id());
                    return Optional.empty();
                } catch (ExecutionException e) {
                    log.debug("node_id={} failed querying peer {} during replay: {}",
                            properties.id(), entry.getKey(), e.getCause().getMessage());
                }
            }
            return Optional.ofNullable(best);
        }
    }

    private enum ApplyPageOutcome {
        APPLIED,
        STALE_CURSOR,
        ABORT
    }
}
