package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.ReplicationTransport.ApplyCode;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.StartupGate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Replica-side event application ({@code ReplicationService.ApplyEvents}, docs/thiet-ke.md section 4
 * "Ap dung tai replica").
 *
 * <p>Checks the sender's epoch (not each event's epoch, decision 13), locks {@code node_state},
 * handles duplicates, gaps, mixed overlapping batches (T28), and conflicts (T06) inside a single
 * transaction so a replica never lands in a half-applied state. Does not write anything extra for S4:
 * when this node is S4's source, the S4 route worker reads {@code operation_log} directly.
 */
@Service
public class ReplicationApplyService {
    private static final Logger log = LoggerFactory.getLogger(ReplicationApplyService.class);

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final ReplicationLogRepository replicationLog;
    private final EventCodec codec;
    private final EventApplier applier;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final TransactionTemplate tx;
    private final StartupGate startupGate;

    public ReplicationApplyService(NodeProperties properties, NodeStateRepository nodeState,
                                   ReplicationLogRepository replicationLog, EventCodec codec,
                                   EventApplier applier, Clock clock,
                                   ApplicationEventPublisher publisher,
                                   PlatformTransactionManager transactionManager,
                                   StartupGate startupGate) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.replicationLog = replicationLog;
        this.codec = codec;
        this.applier = applier;
        this.clock = clock;
        this.publisher = publisher;
        this.tx = new TransactionTemplate(transactionManager);
        this.startupGate = startupGate;
    }

    /**
     * Validates and applies a contiguous ascending batch of events on this replica.
     *
     * @throws IllegalArgumentException if the batch is empty, non-contiguous, targets another node,
     *         contains duplicate event IDs within itself, or has an invalid epoch/payload
     * @throws NodeUnavailableException if the startup check has not finished, or this node is
     *         {@code QUARANTINED} or {@code RESTORING}
     * @throws NodeNotReplicaException if this node is {@code PRIMARY} and {@code senderEpoch >= nodeEpoch}
     */
    public DeliveryReceipt applyEvents(String sourceNodeId, String destinationNodeId,
                                       long senderEpoch, List<EventEnvelope> events) {
        validateBatch(destinationNodeId, senderEpoch, events);
        AtomicBoolean observedNewerEpoch = new AtomicBoolean(false);
        try {
            return Objects.requireNonNull(tx.execute(status ->
                    applyInTransaction(sourceNodeId, senderEpoch, events, observedNewerEpoch)));
        } catch (NodeNotReplicaException error) {
            if (observedNewerEpoch.get()) {
                publisher.publishEvent(new StaleEpochDetected(senderEpoch, sourceNodeId, "ApplyEvents"));
            }
            throw error;
        } catch (ReplicaDivergedException divergence) {
            return quarantineAfterDivergence(sourceNodeId, senderEpoch, divergence);
        }
    }

    private DeliveryReceipt applyInTransaction(String sourceNodeId, long senderEpoch, List<EventEnvelope> events,
                                               AtomicBoolean observedNewerEpoch) {
        long firstSeq = events.get(0).seq();
        long lastSeq = events.get(events.size() - 1).seq();
        UUID firstEventId = events.get(0).eventId();

        NodeState state = nodeState.lockForWrite();
        if (!startupGate.isOpen()) {
            log.warn("node_id={} UNAVAILABLE startup check not finished source={} sender_epoch={} seq={}..{} event_id={}",
                    properties.id(), sourceNodeId, senderEpoch, firstSeq, lastSeq, firstEventId);
            throw new NodeUnavailableException("node is starting: startup check not finished");
        }
        if (!"READY".equals(state.status())) {
            log.warn("node_id={} UNAVAILABLE status={} source={} sender_epoch={} seq={}..{} event_id={}",
                    properties.id(), state.status(), sourceNodeId, senderEpoch, firstSeq, lastSeq, firstEventId);
            NodeUnavailableException.requireReady(state.status());
        }

        if (senderEpoch < state.epoch()) {
            log.warn("node_id={} STALE_EPOCH source={} sender_epoch={} epoch={} seq={}..{} event_id={} last_applied_seq={}",
                    properties.id(), sourceNodeId, senderEpoch, state.epoch(), firstSeq, lastSeq, firstEventId,
                    state.lastAppliedSeq());
            return new DeliveryReceipt(ApplyCode.STALE_EPOCH, state.epoch(), state.lastAppliedSeq(),
                    "Sender epoch " + senderEpoch + " is older than node epoch " + state.epoch());
        }

        if (!"REPLICA".equals(state.role())) {
            if (senderEpoch > state.epoch()) {
                observedNewerEpoch.set(true);
            }
            log.warn("node_id={} rejected ApplyEvents: role={} source={} sender_epoch={} epoch={} seq={}..{} event_id={}",
                    properties.id(), state.role(), sourceNodeId, senderEpoch, state.epoch(), firstSeq, lastSeq, firstEventId);
            throw new NodeNotReplicaException("Node " + properties.id() + " is " + state.role());
        }

        long epoch = state.epoch();
        if (senderEpoch > epoch) {
            nodeState.advanceEpoch(senderEpoch);
            epoch = senderEpoch;
            log.info("node_id={} epoch advanced {} -> {} source={} seq={}..{} event_id={}",
                    properties.id(), state.epoch(), epoch, sourceNodeId, firstSeq, lastSeq, firstEventId);
        }

        long applied = state.lastAppliedSeq();
        if (firstSeq > applied + 1) {
            log.warn("node_id={} GAP_DETECTED source={} epoch={} seq={}..{} event_id={} last_applied_seq={}",
                    properties.id(), sourceNodeId, epoch, firstSeq, lastSeq, firstEventId, applied);
            return new DeliveryReceipt(ApplyCode.GAP_DETECTED, epoch, applied,
                    "Expected next seq " + (applied + 1) + " but received " + firstSeq);
        }

        Optional<DeliveryReceipt> overlapConflict = checkAlreadyApplied(sourceNodeId, epoch, applied, events);
        if (overlapConflict.isPresent()) {
            return overlapConflict.get();
        }

        List<EventEnvelope> newEvents = events.stream().filter(e -> e.seq() > applied).toList();
        if (newEvents.isEmpty()) {
            log.debug("node_id={} DUPLICATE source={} epoch={} seq={}..{} event_id={} last_applied_seq={}",
                    properties.id(), sourceNodeId, epoch, firstSeq, lastSeq, firstEventId, applied);
            return new DeliveryReceipt(ApplyCode.DUPLICATE, epoch, applied, "All events already applied");
        }

        Optional<DeliveryReceipt> reusedEventId = checkEventIdReuse(sourceNodeId, epoch, applied, newEvents);
        if (reusedEventId.isPresent()) {
            return reusedEventId.get();
        }

        for (EventEnvelope event : newEvents) {
            try {
                applier.apply(event, clock.instant());
            } catch (IllegalStateException | DuplicateKeyException divergence) {
                // Only the applier's "cannot apply to current data" signals mean divergence; any other
                // failure propagates (rolls back, no quarantine).
                throw new ReplicaDivergedException(event, divergence);
            }
            nodeState.markApplied(event.seq());
        }
        publisher.publishEvent(new EventsCommitted(lastSeq));

        // desktop-ui (ReplicationLogParser) reads this line to show the replication; change both together.
        log.info("node_id={} APPLIED source={} epoch={} seq={}..{} applied_count={} event_id={} last_applied_seq={}",
                properties.id(), sourceNodeId, epoch, firstSeq, lastSeq, newEvents.size(),
                firstEventId, lastSeq);
        return new DeliveryReceipt(ApplyCode.APPLIED, epoch, lastSeq,
                "Applied " + newEvents.size() + " event(s)");
    }

    /**
     * Mixed or duplicate batch (T28): compares every incoming event at or below {@code applied} with the
     * stored one. Any difference, or a missing log row, is a {@code CONFLICT} for the whole batch.
     */
    private Optional<DeliveryReceipt> checkAlreadyApplied(String sourceNodeId, long epoch, long applied,
                                                          List<EventEnvelope> events) {
        long firstSeq = events.get(0).seq();
        if (firstSeq > applied) {
            return Optional.empty();
        }
        long lastSeq = events.get(events.size() - 1).seq();
        Map<Long, EventEnvelope> existingBySeq = replicationLog.findBySeqRange(firstSeq, Math.min(lastSeq, applied));
        for (EventEnvelope incoming : events) {
            if (incoming.seq() > applied) {
                break;
            }
            EventEnvelope existing = existingBySeq.get(incoming.seq());
            if (existing == null) {
                return Optional.of(conflict(sourceNodeId, epoch, applied, incoming,
                        "Missing operation_log entry at already-applied seq " + incoming.seq()));
            }
            if (!sameContent(existing, incoming)) {
                return Optional.of(conflict(sourceNodeId, epoch, applied, incoming,
                        "Conflicting content at seq " + incoming.seq()));
            }
        }
        return Optional.empty();
    }

    /** A new event whose {@code event_id} is already stored at another seq means the replica diverged. */
    private Optional<DeliveryReceipt> checkEventIdReuse(String sourceNodeId, long epoch, long applied,
                                                        List<EventEnvelope> newEvents) {
        Map<UUID, Long> existingEventIds = replicationLog.findSeqByEventIds(
                newEvents.stream().map(EventEnvelope::eventId).toList());
        return newEvents.stream()
                .filter(e -> existingEventIds.containsKey(e.eventId()))
                .findFirst()
                .map(e -> conflict(sourceNodeId, epoch, applied, e, "Duplicate event_id " + e.eventId()
                        + " already stored at seq " + existingEventIds.get(e.eventId()) + ", received at seq " + e.seq()));
    }

    /** Quarantines this node in the caller's transaction and builds the {@code CONFLICT} reply. */
    private DeliveryReceipt conflict(String sourceNodeId, long epoch, long applied, EventEnvelope event,
                                     String reason) {
        nodeState.markQuarantined();
        logConflict(sourceNodeId, epoch, applied, event, reason);
        return new DeliveryReceipt(ApplyCode.CONFLICT, epoch, applied, reason);
    }

    private void logConflict(String sourceNodeId, long epoch, long applied, EventEnvelope event, String reason) {
        log.error("node_id={} CONFLICT source={} epoch={} seq={} event_id={} request_id={} last_applied_seq={} reason={}",
                properties.id(), sourceNodeId, epoch, event.seq(), event.eventId(), event.requestId(), applied, reason);
    }

    /**
     * Runs after the apply transaction rolled back because a new event could not be applied to the
     * replica's current tables (data diverged from the source). Persists {@code QUARANTINED} in a
     * fresh transaction so the rollback of the batch never undoes the quarantine state. If the node is no
     * longer a {@code READY} replica by then (promoted, or already quarantined/restoring), its state is left
     * as is. Package-private for {@code ReplicationApplyIT}.
     */
    DeliveryReceipt quarantineAfterDivergence(String sourceNodeId, long senderEpoch,
                                                      ReplicaDivergedException cause) {
        EventEnvelope failed = cause.event();
        return Objects.requireNonNull(tx.execute(status -> {
            NodeState state = nodeState.lockForWrite();
            long currentEpoch = state.epoch();
            if ("REPLICA".equals(state.role()) && "READY".equals(state.status())) {
                if (senderEpoch > currentEpoch) {
                    nodeState.advanceEpoch(senderEpoch);
                    currentEpoch = senderEpoch;
                }
                nodeState.markQuarantined();
            }
            String reason = cause.getMessage();
            logConflict(sourceNodeId, currentEpoch, state.lastAppliedSeq(), failed, reason);
            return new DeliveryReceipt(ApplyCode.CONFLICT, currentEpoch, state.lastAppliedSeq(), reason);
        }));
    }

    /**
     * Format checks done before locking {@code node_state}; a malformed batch changes nothing.
     * {@code destination_node_id} may be empty (only a non-empty value must name this node), and
     * {@code source_node_id} is not checked: it is used for logs only, while ordering and fencing rely
     * on {@code seq} and the sender epoch.
     */
    private void validateBatch(String destinationNodeId, long senderEpoch, List<EventEnvelope> events) {
        if (senderEpoch < 1) {
            throw new IllegalArgumentException("senderEpoch must be >= 1: " + senderEpoch);
        }
        if (events == null || events.isEmpty()) {
            throw new IllegalArgumentException("Event batch must not be empty");
        }
        if (destinationNodeId != null && !destinationNodeId.isBlank()
                && !properties.id().equals(destinationNodeId)) {
            throw new IllegalArgumentException("Batch destination " + destinationNodeId
                    + " does not match node " + properties.id());
        }
        Set<UUID> seenIds = new HashSet<>();
        long previousSeq = -1;
        long previousEpoch = 0;
        for (int i = 0; i < events.size(); i++) {
            EventEnvelope event = events.get(i);
            if (event == null) {
                throw new IllegalArgumentException("Event at index " + i + " is null");
            }
            if (i > 0 && event.seq() != previousSeq + 1) {
                throw new IllegalArgumentException("Event batch seq is not contiguous ascending: "
                        + previousSeq + " -> " + event.seq());
            }
            // A sender in epoch E only holds history up to E, and epochs never decrease along seq.
            if (event.epoch() > senderEpoch) {
                throw new IllegalArgumentException("Event epoch " + event.epoch() + " at seq " + event.seq()
                        + " is newer than sender epoch " + senderEpoch);
            }
            if (event.epoch() < previousEpoch) {
                throw new IllegalArgumentException("Event epoch decreases at seq " + event.seq() + ": "
                        + previousEpoch + " -> " + event.epoch());
            }
            previousEpoch = event.epoch();
            if (!seenIds.add(event.eventId())) {
                throw new IllegalArgumentException("Duplicate event_id within batch: " + event.eventId());
            }
            codec.payload(event);
            previousSeq = event.seq();
        }
    }

    private boolean sameContent(EventEnvelope existing, EventEnvelope incoming) {
        return codec.toReplicationEvent(existing).equals(codec.toReplicationEvent(incoming));
    }
}
