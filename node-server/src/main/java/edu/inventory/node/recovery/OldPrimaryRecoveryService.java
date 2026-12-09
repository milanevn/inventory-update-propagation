package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.domain.EventType;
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
import edu.inventory.node.replication.StaleEpochDetected;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Handles an old primary returning after a promote (docs/thiet-ke.md, section 6 "Primary cũ quay lại"):
 * <ol>
 *   <li>On startup, {@link StartupCheck} step 2 transitions a stored {@code PRIMARY} that sees a higher
 *       epoch to {@code REPLICA} + {@code QUARANTINED} while keeping its data.</li>
 *   <li>While running, observing a higher epoch ({@link StaleEpochDetected} from {@code STALE_EPOCH},
 *       {@code GetStatus}, {@code FetchEvents}, or {@code ApplyEvents}) immediately steps the node down to
 *       {@code REPLICA} + {@code QUARANTINED} under {@code node_state} lock so no further writes commit.</li>
 *   <li>Before clearing local data, fetches the new primary's history via {@code FetchEvents}, finds the
 *       {@code start_seq} of the next epoch after this node's old epoch in the new primary's
 *       {@code epoch_history} ({@code EPOCH_START} events, since epochs are per-node {@code mod 4} and not
 *       necessarily {@code oldEpoch + 1}), and logs all discarded local events with {@code seq >= start_seq}
 *       (and any earlier {@code event_id} divergence) as the lost-updates list.</li>
 *   <li>Clears local data, replays from the new primary via {@link EventApplier}, verifies the inventory
 *       invariant, and returns to {@code REPLICA} + {@code READY} (where S1/S2 receive immediately).</li>
 * </ol>
 */
@Service
public class OldPrimaryRecoveryService {
    private static final Logger log = LoggerFactory.getLogger(OldPrimaryRecoveryService.class);

    static final int FETCH_LIMIT = ReplicationFetchService.MAX_LIMIT;

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final RecoveryRepository recoveryRepository;
    private final EventApplier applier;
    private final InvariantRepository invariantRepository;
    private final PeerStatusClient peerStatusClient;
    private final ReplayFetchClient fetchClient;
    private final StartupGate startupGate;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final TransactionTemplate tx;

    public OldPrimaryRecoveryService(NodeProperties properties,
                                     NodeStateRepository nodeState,
                                     RecoveryRepository recoveryRepository,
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
     * Immediately steps a running {@code PRIMARY} down to {@code REPLICA} ({@code QUARANTINED}) when
     * replication observes a peer in a higher epoch. Local data is kept intact until the lost-updates
     * list has been logged.
     */
    @EventListener
    public void onStaleEpoch(StaleEpochDetected event) {
        stepDownIfStale(event.observedEpoch(), event.peerId(), event.source());
    }

    /**
     * Steps down if this node is still {@code PRIMARY} at an epoch strictly lower than {@code observedEpoch}.
     *
     * @return {@code true} if the node transitioned from {@code PRIMARY} to {@code REPLICA} ({@code QUARANTINED})
     */
    public boolean stepDownIfStale(long observedEpoch, String peerId, String source) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            NodeState locked = nodeState.lockForWrite();
            if (!"PRIMARY".equals(locked.role()) || observedEpoch <= locked.epoch()) {
                return false;
            }
            nodeState.assignRole("REPLICA", "QUARANTINED");
            publisher.publishEvent(new OldPrimarySteppedDown(locked.epoch(), observedEpoch));
            log.warn("node_id={} stepping down PRIMARY -> REPLICA (QUARANTINED): observed_epoch={} > local_epoch={} "
                            + "peer={} via={} last_issued_seq={} last_applied_seq={}",
                    properties.id(), observedEpoch, locked.epoch(), peerId, source,
                    locked.lastIssuedSeq(), locked.lastAppliedSeq());
            return true;
        }));
    }

    /**
     * Runs one recovery pass for a stepped-down old primary ({@code REPLICA} + {@code QUARANTINED} with
     * a serving primary at a higher epoch) or resumes an interrupted {@code RESTORING} replay.
     *
     * @return a {@link RecoveryReport} when recovery finishes and transitions the node back to {@code READY}
     */
    public Optional<RecoveryReport> recoverOnce() {
        if (!startupGate.isOpen()) {
            return Optional.empty();
        }
        NodeState state = nodeState.read();
        if (!"REPLICA".equals(state.role())) {
            return Optional.empty();
        }

        if ("QUARANTINED".equals(state.status())) {
            Optional<PeerStatus> newerPrimary = findServingPrimary(state.epoch() + 1);
            if (newerPrimary.isEmpty()) {
                return Optional.empty();
            }
            return recoverQuarantinedOldPrimary(state, newerPrimary.get());
        }

        if ("RESTORING".equals(state.status())) {
            Optional<PeerStatus> primary = findServingPrimary(state.epoch());
            if (primary.isEmpty()) {
                return Optional.empty();
            }
            return replayRemainingAndFinish(primary.get(), state.epoch(), OptionalLong.empty(), OptionalLong.empty(), List.of());
        }

        return Optional.empty();
    }

    private Optional<RecoveryReport> recoverQuarantinedOldPrimary(NodeState quarantinedState, PeerStatus primary) {
        long oldEpoch = quarantinedState.epoch();
        FetchedHistory history;
        try {
            history = fetchAllFromPrimary(primary, oldEpoch);
        } catch (ReplicationTransportException | IllegalArgumentException error) {
            log.warn("node_id={} old primary FetchEvents from primary={} failed before wipe: {}",
                    properties.id(), primary.nodeId(), error.getMessage());
            return Optional.empty();
        }

        List<EventEnvelope> localEvents = recoveryRepository.findAllOperationLogEvents();
        LostUpdatesAnalysis analysis = analyzeLostUpdates(oldEpoch, localEvents, history.events());
        if (analysis.nextEpoch().isEmpty() && primary.lastAppliedSeq() > history.highWatermarkSeq()) {
            // Policy on the source (e.g. S3 delay or S4 batch) is still holding EPOCH_START; wait before wiping.
            log.debug("node_id={} waiting for next epoch EPOCH_START from primary={} (high_watermark={} < primary_seq={})",
                    properties.id(), primary.nodeId(), history.highWatermarkSeq(), primary.lastAppliedSeq());
            return Optional.empty();
        }

        // Step 2: log and print the lost-updates list BEFORE clearing local data.
        logLostUpdates(oldEpoch, primary.epoch(), analysis);

        // Step 3a: clear local data and switch to RESTORING atomically in one transaction.
        boolean transitioned = Boolean.TRUE.equals(tx.execute(status -> {
            if (!startupGate.isOpen()) {
                return false;
            }
            NodeState locked = nodeState.lockForWrite();
            if (!"REPLICA".equals(locked.role()) || !"QUARANTINED".equals(locked.status())
                    || locked.epoch() != oldEpoch) {
                return false;
            }
            recoveryRepository.clearAllDataForReplay();
            nodeState.resetForReplay();
            publisher.publishEvent(new RecoveryDataCleared());
            log.info("node_id={} cleared old-primary data and marked RESTORING (old_epoch={} primary={} new_epoch={})",
                    properties.id(), oldEpoch, primary.nodeId(), primary.epoch());
            return true;
        }));
        if (!transitioned) {
            return Optional.empty();
        }

        // Step 3b: apply already-fetched history in pages, then catch up any tail written meanwhile.
        if (!applyFetchedEventsInPages(primary.nodeId(), history.events())) {
            return Optional.empty();
        }
        return replayRemainingAndFinish(primary, oldEpoch, analysis.nextEpoch(), analysis.cutoffStartSeq(),
                analysis.lostUpdates());
    }

    private FetchedHistory fetchAllFromPrimary(PeerStatus primary, long localEpoch) {
        List<EventEnvelope> collected = new ArrayList<>();
        long afterSeq = 0;
        long highWatermark = 0;
        long requestEpoch = Math.max(localEpoch, primary.epoch());
        while (true) {
            FetchBatch batch = fetchClient.fetchEvents(primary.nodeId(), properties.id(), requestEpoch, afterSeq,
                    FETCH_LIMIT);
            collected.addAll(batch.events());
            highWatermark = batch.highWatermarkSeq();
            long nextSeq = batch.events().isEmpty()
                    ? afterSeq
                    : batch.events().get(batch.events().size() - 1).seq();
            if (nextSeq >= highWatermark || batch.events().isEmpty()) {
                return new FetchedHistory(collected, highWatermark);
            }
            afterSeq = nextSeq;
        }
    }

    private boolean applyFetchedEventsInPages(String sourceNodeId, List<EventEnvelope> events) {
        if (events.isEmpty()) {
            return true;
        }
        for (int offset = 0; offset < events.size(); offset += FETCH_LIMIT) {
            List<EventEnvelope> page = events.subList(offset, Math.min(offset + FETCH_LIMIT, events.size()));
            long expectedAfterSeq = page.get(0).seq() - 1;
            ApplyPageOutcome outcome = applyReplayPage(expectedAfterSeq, page);
            if (outcome == ApplyPageOutcome.ABORT) {
                return false;
            }
            EventEnvelope first = page.get(0);
            EventEnvelope last = page.get(page.size() - 1);
            log.info("node_id={} old-primary replay applied source={} seq={}..{} event_id={}",
                    properties.id(), sourceNodeId, first.seq(), last.seq(), first.eventId());
        }
        return true;
    }

    private Optional<RecoveryReport> replayRemainingAndFinish(PeerStatus primary,
                                                              long oldEpoch,
                                                              OptionalLong nextEpoch,
                                                              OptionalLong cutoffStartSeq,
                                                              List<EventEnvelope> lostUpdates) {
        while (true) {
            if (!startupGate.isOpen()) {
                return Optional.empty();
            }
            NodeState current = nodeState.read();
            if (!"REPLICA".equals(current.role()) || !"RESTORING".equals(current.status())) {
                return Optional.empty();
            }
            long afterSeq = current.lastAppliedSeq();
            long requestEpoch = Math.max(current.epoch(), primary.epoch());
            FetchBatch batch;
            try {
                batch = fetchClient.fetchEvents(primary.nodeId(), properties.id(), requestEpoch, afterSeq, FETCH_LIMIT);
            } catch (ReplicationTransportException | IllegalArgumentException error) {
                log.warn("node_id={} old-primary replay FetchEvents from primary={} after_seq={} failed: {}",
                        properties.id(), primary.nodeId(), afterSeq, error.getMessage());
                return Optional.empty();
            }

            if (!batch.events().isEmpty()) {
                ApplyPageOutcome outcome = applyReplayPage(afterSeq, batch.events());
                if (outcome == ApplyPageOutcome.ABORT) {
                    return Optional.empty();
                }
                if (outcome == ApplyPageOutcome.STALE_CURSOR) {
                    continue;
                }
                EventEnvelope first = batch.events().get(0);
                EventEnvelope last = batch.events().get(batch.events().size() - 1);
                log.info("node_id={} old-primary replay applied source={} seq={}..{} event_id={} high_watermark_seq={}",
                        properties.id(), primary.nodeId(), first.seq(), last.seq(), first.eventId(),
                        batch.highWatermarkSeq());
            }

            long currentSeq = batch.events().isEmpty()
                    ? afterSeq
                    : batch.events().get(batch.events().size() - 1).seq();
            if (currentSeq >= batch.highWatermarkSeq()) {
                return finishRecovery(primary, oldEpoch, nextEpoch, cutoffStartSeq, lostUpdates);
            }
            if (batch.events().isEmpty()) {
                return Optional.empty();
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
                        throw new IllegalStateException("Non-contiguous seq during old-primary replay: expected "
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
            log.error("node_id={} old-primary replay failed applying seq={}..{} event_id={}: {}; marking QUARANTINED",
                    properties.id(), events.get(0).seq(), events.get(events.size() - 1).seq(),
                    events.get(0).eventId(), divergence.getMessage(), divergence);
            quarantineIfStillRestoring();
            return ApplyPageOutcome.ABORT;
        }
    }

    private Optional<RecoveryReport> finishRecovery(PeerStatus primary,
                                                    long oldEpoch,
                                                    OptionalLong nextEpoch,
                                                    OptionalLong cutoffStartSeq,
                                                    List<EventEnvelope> lostUpdates) {
        NodeState completed = tx.execute(status -> {
            if (!startupGate.isOpen()) {
                return null;
            }
            NodeState locked = nodeState.lockForWrite();
            if (!"REPLICA".equals(locked.role()) || !"RESTORING".equals(locked.status())) {
                return null;
            }
            List<InvariantViolation> violations = invariantRepository.findViolations();
            if (!violations.isEmpty()) {
                nodeState.markQuarantined();
                log.error("node_id={} old-primary recovery invariant check failed after replay; marked QUARANTINED violations={}",
                        properties.id(), violations);
                return null;
            }
            if (primary.epoch() > locked.epoch()) {
                nodeState.advanceEpoch(primary.epoch());
            }
            nodeState.markReadyFromRestoring();
            if (locked.lastAppliedSeq() > 0) {
                publisher.publishEvent(new EventsCommitted(locked.lastAppliedSeq()));
            }
            NodeState updated = nodeState.read();
            log.info("node_id={} old-primary recovery completed RESTORING -> READY epoch={} last_applied_seq={}",
                    properties.id(), updated.epoch(), updated.lastAppliedSeq());
            return updated;
        });
        if (completed == null) {
            return Optional.empty();
        }
        return Optional.of(new RecoveryReport(
                oldEpoch,
                completed.epoch(),
                nextEpoch,
                cutoffStartSeq,
                List.copyOf(lostUpdates),
                completed.lastAppliedSeq()));
    }

    private void quarantineIfStillRestoring() {
        tx.executeWithoutResult(status -> {
            NodeState locked = nodeState.lockForWrite();
            if ("REPLICA".equals(locked.role()) && "RESTORING".equals(locked.status())) {
                nodeState.markQuarantined();
            }
        });
    }

    private void logLostUpdates(long oldEpoch, long newPrimaryEpoch, LostUpdatesAnalysis analysis) {
        String nextEpochText = analysis.nextEpoch().isPresent()
                ? Long.toString(analysis.nextEpoch().getAsLong())
                : "unknown";
        String cutoffText = analysis.cutoffStartSeq().isPresent()
                ? Long.toString(analysis.cutoffStartSeq().getAsLong())
                : "none";
        if (analysis.lostUpdates().isEmpty()) {
            log.info("node_id={} LOST UPDATES report (old_epoch={} new_epoch={} next_epoch={} cutoff_start_seq={}): "
                            + "0 lost updates before replay",
                    properties.id(), oldEpoch, newPrimaryEpoch, nextEpochText, cutoffText);
            return;
        }
        log.warn("node_id={} LOST UPDATES report (old_epoch={} new_epoch={} next_epoch={} cutoff_start_seq={}): "
                        + "{} event(s) discarded before replay",
                properties.id(), oldEpoch, newPrimaryEpoch, nextEpochText, cutoffText,
                analysis.lostUpdates().size());
        for (EventEnvelope lost : analysis.lostUpdates()) {
            log.warn("node_id={} LOST UPDATE epoch={} seq={} type={} event_id={} request_id={} payload={}",
                    properties.id(), lost.epoch(), lost.seq(), lost.type(), lost.eventId(),
                    lost.requestId(), lost.payloadJson());
        }
    }

    /**
     * Pure computation of the lost-updates list (docs/thiet-ke.md, section 6 "Primary cũ quay lại", step 2):
     * finds the smallest {@code EPOCH_START} epoch strictly greater than {@code oldEpoch} in the new primary's
     * log (representing the next epoch in {@code epoch_history}, which is not necessarily {@code oldEpoch + 1}
     * because epochs are allocated per node {@code mod 4}), and also compares {@code event_id} per {@code seq}
     * to catch any earlier divergence. All local events with {@code seq >= cutoffStartSeq} are discarded as lost.
     */
    static LostUpdatesAnalysis analyzeLostUpdates(long oldEpoch,
                                                  List<EventEnvelope> localEvents,
                                                  List<EventEnvelope> primaryEvents) {
        EventEnvelope nextEpochStart = null;
        Map<Long, EventEnvelope> primaryBySeq = new HashMap<>(primaryEvents.size());
        for (EventEnvelope event : primaryEvents) {
            primaryBySeq.put(event.seq(), event);
            if (event.type() == EventType.EPOCH_START && event.epoch() > oldEpoch) {
                if (nextEpochStart == null || event.epoch() < nextEpochStart.epoch()) {
                    nextEpochStart = event;
                }
            }
        }

        long firstDivergedSeq = -1L;
        for (EventEnvelope local : localEvents) {
            EventEnvelope primary = primaryBySeq.get(local.seq());
            if (primary == null || !primary.eventId().equals(local.eventId())) {
                firstDivergedSeq = local.seq();
                break;
            }
        }

        OptionalLong nextEpoch = nextEpochStart == null
                ? OptionalLong.empty()
                : OptionalLong.of(nextEpochStart.epoch());

        long cutoff = -1L;
        if (nextEpochStart != null) {
            cutoff = firstDivergedSeq > 0
                    ? Math.min(nextEpochStart.seq(), firstDivergedSeq)
                    : nextEpochStart.seq();
        } else if (firstDivergedSeq > 0) {
            cutoff = firstDivergedSeq;
        }

        if (cutoff < 1L) {
            return new LostUpdatesAnalysis(nextEpoch, OptionalLong.empty(), List.of());
        }
        long finalCutoff = cutoff;
        List<EventEnvelope> lost = localEvents.stream()
                .filter(event -> event.seq() >= finalCutoff)
                .toList();
        return new LostUpdatesAnalysis(nextEpoch, OptionalLong.of(finalCutoff), lost);
    }

    Optional<PeerStatus> findServingPrimary(long minEpoch) {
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
                    if ("PRIMARY".equals(peer.role()) && "READY".equals(peer.status()) && peer.epoch() >= minEpoch) {
                        if (best == null || peer.epoch() > best.epoch()) {
                            best = peer;
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.debug("node_id={} interrupted while searching for new primary", properties.id());
                    return Optional.empty();
                } catch (ExecutionException e) {
                    log.debug("node_id={} failed querying peer {} during old-primary recovery: {}",
                            properties.id(), entry.getKey(), e.getCause().getMessage());
                }
            }
            return Optional.ofNullable(best);
        }
    }

    public record LostUpdatesAnalysis(OptionalLong nextEpoch,
                                      OptionalLong cutoffStartSeq,
                                      List<EventEnvelope> lostUpdates) {
    }

    public record RecoveryReport(long oldEpoch,
                                 long newEpoch,
                                 OptionalLong nextEpoch,
                                 OptionalLong cutoffStartSeq,
                                 List<EventEnvelope> lostUpdates,
                                 long replayedSeq) {
    }

    private record FetchedHistory(List<EventEnvelope> events, long highWatermarkSeq) {
    }

    private enum ApplyPageOutcome {
        APPLIED,
        STALE_CURSOR,
        ABORT
    }
}
