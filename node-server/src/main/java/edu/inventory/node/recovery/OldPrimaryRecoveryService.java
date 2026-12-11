package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.domain.EventType;
import edu.inventory.node.config.NodeProperties;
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
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Handles the old-primary-specific steps when a former primary returns after a promote
 * (docs/thiet-ke.md, section 6 "Primary cũ quay lại"):
 * <ol>
 *   <li>On startup, {@link StartupCheck} step 2 transitions a stored {@code PRIMARY} that sees a higher
 *       epoch to {@code REPLICA} + {@code QUARANTINED} while keeping its data.</li>
 *   <li>While running, observing a higher epoch ({@link StaleEpochDetected} from {@code STALE_EPOCH},
 *       {@code GetStatus}, {@code FetchEvents}, or {@code ApplyEvents}) immediately steps the node down to
 *       {@code REPLICA} + {@code QUARANTINED} under {@code node_state} lock so no further writes commit.</li>
 *   <li>Before clearing local data, fetches the new primary's history via {@code FetchEvents}, finds the
 *       {@code start_seq} of the next epoch after this node's old epoch in the new primary's
 *       {@code epoch_history} ({@code EPOCH_START} events, since epochs are per-node {@code mod 4} and not
 *       necessarily {@code oldEpoch + 1}), logs all discarded local events with {@code seq >= start_seq}
 *       (and any earlier {@code event_id} divergence) as the lost-updates list, then clears local data and
 *       transitions to {@code RESTORING} so {@link ReplayService} performs the replay.</li>
 * </ol>
 */
@Service
public class OldPrimaryRecoveryService {
    private static final Logger log = LoggerFactory.getLogger(OldPrimaryRecoveryService.class);

    static final int FETCH_LIMIT = ReplicationFetchService.MAX_LIMIT;

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final RecoveryRepository recoveryRepository;
    private final ReplayFetchClient fetchClient;
    private final StartupGate startupGate;
    private final ApplicationEventPublisher publisher;
    private final TransactionTemplate tx;

    public OldPrimaryRecoveryService(NodeProperties properties,
                                     NodeStateRepository nodeState,
                                     RecoveryRepository recoveryRepository,
                                     ReplayFetchClient fetchClient,
                                     StartupGate startupGate,
                                     ApplicationEventPublisher publisher,
                                     PlatformTransactionManager transactionManager) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.recoveryRepository = recoveryRepository;
        this.fetchClient = fetchClient;
        this.startupGate = startupGate;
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
     * Prepares a stepped-down old primary ({@code REPLICA} + {@code QUARANTINED} with
     * {@code last_issued_seq > 0} and a serving primary at a strictly higher epoch) for replay:
     * fetches the new primary's history, logs the lost-updates list before wiping, then atomically
     * clears local data and marks {@code RESTORING} for {@link ReplayService} to finish replay.
     *
     * @return the logged {@link LostUpdatesAnalysis} when local data was cleared and {@code RESTORING}
     *         was committed; empty when not eligible, when the new primary is unreachable, or while
     *         policy filtering still holds back the next epoch's {@code EPOCH_START}
     */
    public Optional<LostUpdatesAnalysis> prepareForReplay(NodeState quarantinedState, PeerStatus primary) {
        if (!startupGate.isOpen()) {
            return Optional.empty();
        }
        if (!"REPLICA".equals(quarantinedState.role())
                || !"QUARANTINED".equals(quarantinedState.status())
                || quarantinedState.lastIssuedSeq() <= 0
                || primary.epoch() <= quarantinedState.epoch()) {
            return Optional.empty();
        }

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

        // Log and print the lost-updates list BEFORE clearing local data.
        logLostUpdates(oldEpoch, primary.epoch(), analysis);

        // Clear local data and switch to RESTORING atomically in one transaction; ReplayService performs the replay.
        boolean transitioned = Boolean.TRUE.equals(tx.execute(status -> {
            if (!startupGate.isOpen()) {
                return false;
            }
            NodeState locked = nodeState.lockForWrite();
            if (!"REPLICA".equals(locked.role()) || !"QUARANTINED".equals(locked.status())
                    || locked.epoch() != oldEpoch || locked.lastIssuedSeq() <= 0) {
                return false;
            }
            recoveryRepository.clearAllDataForReplay();
            nodeState.resetForReplay();
            publisher.publishEvent(new RecoveryDataCleared());
            log.info("node_id={} cleared old-primary data and marked RESTORING (old_epoch={} primary={} new_epoch={})",
                    properties.id(), oldEpoch, primary.nodeId(), primary.epoch());
            return true;
        }));
        return transitioned ? Optional.of(analysis) : Optional.empty();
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
                    lost.requestId() == null ? "none" : lost.requestId(), lost.payloadJson());
        }
    }

    /**
     * Computes the lost-updates list for an old primary returning after a promote (docs/thiet-ke.md,
     * section 6 "Primary cũ quay lại", step 2):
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

    public record LostUpdatesAnalysis(OptionalLong nextEpoch,
                                      OptionalLong cutoffStartSeq,
                                      List<EventEnvelope> lostUpdates) {
    }

    private record FetchedHistory(List<EventEnvelope> events, long highWatermarkSeq) {
    }
}
