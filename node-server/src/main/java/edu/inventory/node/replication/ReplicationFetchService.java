package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicyRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * Serves {@code ReplicationService.FetchEvents(after_seq, limit 1..500)} for recovery replay
 * (docs/thiet-ke.md, sections 5 and 6).
 *
 * <p>Rejects requests whose {@code epoch} is newer than this node's epoch (indicating this node is
 * a stale primary) and publishes {@link StaleEpochDetected} so {@code recovery} can step it down.
 *
 * <p>Replay keeps each node's receiving rule (S3 delay, S4 whole batches) by returning only what the
 * requester's {@link ReplicationPolicy} selects from the read events, exactly as the sender does;
 * the policy is applied again after each selection, so every complete S4 batch in the page is
 * returned. A requester without a policy gets no events. When the policy holds events back,
 * {@code high_watermark_seq} is the last returned seq (or {@code after_seq}), so the requester sees
 * itself caught up as far as its rule allows; the rest arrives through normal sending later. If the
 * page was full and something was returned, the held-back tail may continue past the page, so
 * {@code high_watermark_seq} is the node's position and the requester asks again. Like the sender,
 * this assumes one S4 batch fits in {@code limit} events.
 */
@Service
public class ReplicationFetchService {
    private static final Logger log = LoggerFactory.getLogger(ReplicationFetchService.class);

    public static final int MIN_LIMIT = 1;
    public static final int MAX_LIMIT = 500;

    private final NodeProperties nodeProperties;
    private final NodeStateRepository nodeState;
    private final ReplicationLogRepository logRepository;
    private final ReplicationPolicyRegistry policies;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final StartupGate startupGate;
    private final TransactionTemplate readOnlyTx;

    public ReplicationFetchService(NodeProperties nodeProperties, NodeStateRepository nodeState,
                                   ReplicationLogRepository logRepository, ReplicationPolicyRegistry policies,
                                   Clock clock, ApplicationEventPublisher publisher, StartupGate startupGate,
                                   PlatformTransactionManager transactionManager) {
        this.nodeProperties = nodeProperties;
        this.nodeState = nodeState;
        this.logRepository = logRepository;
        this.policies = policies;
        this.clock = clock;
        this.publisher = publisher;
        this.startupGate = startupGate;
        this.readOnlyTx = new TransactionTemplate(transactionManager);
        this.readOnlyTx.setReadOnly(true);
    }

    /**
     * Reads committed events with {@code seq > afterSeq} (up to {@code limit} in {@code 1..500}) and
     * returns the prefix the requester's policy selects.
     *
     * @throws IllegalArgumentException if arguments are outside contract bounds
     * @throws NodeUnavailableException while the startup check has not finished, or if this node is
     *         {@code QUARANTINED} or {@code RESTORING}
     * @throws StaleEpochFetchException if {@code requestEpoch > nodeState.epoch()}
     */
    public FetchResult fetchEvents(String requestingNodeId, long requestEpoch, long afterSeq, int limit) {
        String requester = normaliseRequester(requestingNodeId);
        if (requestEpoch < 1) {
            throw new IllegalArgumentException("epoch must be >= 1: " + requestEpoch);
        }
        if (afterSeq < 0) {
            throw new IllegalArgumentException("after_seq must be >= 0: " + afterSeq);
        }
        if (limit < MIN_LIMIT || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit must be in " + MIN_LIMIT + ".." + MAX_LIMIT + ": " + limit);
        }
        if (!startupGate.isOpen()) {
            log.warn("node_id={} UNAVAILABLE startup check not finished FetchEvents requester={} request_epoch={} after_seq={}",
                    nodeProperties.id(), requester, requestEpoch, afterSeq);
        }
        startupGate.requireOpen();

        SnapshotRead snapshot = Objects.requireNonNull(readOnlyTx.execute(status -> {
            NodeState state = nodeState.read();
            NodeUnavailableException.requireReady(state.status());
            if (requestEpoch > state.epoch()) {
                return new SnapshotRead(state, List.of());
            }
            return new SnapshotRead(state, logRepository.findAfterSeq(afterSeq, limit));
        }));
        NodeState state = snapshot.state();

        if (requestEpoch > state.epoch()) {
            log.warn("node_id={} rejecting FetchEvents from requester={} request_epoch={} > epoch={} after_seq={}",
                    nodeProperties.id(), requester, requestEpoch, state.epoch(), afterSeq);
            publisher.publishEvent(new StaleEpochDetected(requestEpoch, requester, "FetchEvents"));
            throw new StaleEpochFetchException("Request epoch " + requestEpoch
                    + " is newer than node epoch " + state.epoch());
        }

        List<CommittedEvent> rows = snapshot.rows();
        if (rows.isEmpty()) {
            return new FetchResult(List.of(), state.lastAppliedSeq());
        }

        Optional<ReplicationPolicy> policy = policies.getPolicyForDestination(requester);
        if (policy.isEmpty()) {
            log.warn("node_id={} FetchEvents requester={} has no replication policy; returning no events after_seq={}",
                    nodeProperties.id(), requester, afterSeq);
            return new FetchResult(List.of(), afterSeq);
        }

        Instant now = clock.instant();
        List<CommittedEvent> selected = selectAll(policy.get(), requester, afterSeq, rows, now);

        List<EventEnvelope> events = selected.stream().map(CommittedEvent::envelope).toList();
        // Nothing due yet (S3) is normal; warn only if waiting would not help (a batch longer than limit).
        if (events.isEmpty() && rows.size() == limit
                && !PolicyHolds.heldOnlyByTime(policy.get(), afterSeq, rows, now)) {
            log.warn("node_id={} FetchEvents requester={} policy selected nothing from a full page of {} events "
                            + "after_seq={}; a batch may not fit in limit", nodeProperties.id(), requester, limit, afterSeq);
        }
        // Everything read was selected, or the page was full and the held-back tail may continue
        // past it (an S4 batch cut by limit): report the node's position so the requester asks again.
        // Otherwise the policy holds the tail back and the requester is caught up as far as it allows.
        boolean moreMayFollow = selected.size() == rows.size() || (rows.size() == limit && !events.isEmpty());
        long highWatermark = moreMayFollow
                ? state.lastAppliedSeq()
                : (events.isEmpty() ? afterSeq : events.get(events.size() - 1).seq());
        log.debug("node_id={} FetchEvents requester={} epoch={} after_seq={} returned={}/{} high_watermark={}{}",
                nodeProperties.id(), requester, state.epoch(), afterSeq, events.size(), rows.size(), highWatermark,
                events.isEmpty() ? "" : " seq=" + events.get(0).seq() + ".." + events.get(events.size() - 1).seq()
                        + " event_id=" + events.get(0).eventId());
        return new FetchResult(events, highWatermark);
    }

    /**
     * Calls the policy repeatedly on the rest of {@code rows}, because a policy may return only part
     * of what is eligible per call (the S4 policy returns one batch), until it selects nothing more.
     */
    private List<CommittedEvent> selectAll(ReplicationPolicy policy, String requester, long afterSeq,
                                           List<CommittedEvent> rows, Instant now) {
        List<CommittedEvent> selected = new ArrayList<>();
        long cursor = afterSeq;
        int offset = 0;
        while (offset < rows.size()) {
            List<CommittedEvent> chunk = policy.selectBatch(cursor, rows.subList(offset, rows.size()), now);
            if (chunk.isEmpty()) {
                break;
            }
            if (chunk.get(0).envelope().seq() != cursor + 1 || chunk.size() > rows.size() - offset) {
                log.error("node_id={} policy for requester={} returned seq={} size={} after cursor={}; "
                                + "returning what was selected before", nodeProperties.id(), requester,
                        chunk.get(0).envelope().seq(), chunk.size(), cursor);
                break;
            }
            selected.addAll(chunk);
            offset += chunk.size();
            cursor = chunk.get(chunk.size() - 1).envelope().seq();
        }
        return selected;
    }

    private static String normaliseRequester(String requestingNodeId) {
        if (requestingNodeId == null || requestingNodeId.isBlank()) {
            throw new IllegalArgumentException("requesting_node_id is required");
        }
        return requestingNodeId.trim().toUpperCase(Locale.ROOT);
    }

    public record FetchResult(List<EventEnvelope> events, long highWatermarkSeq) {
    }

    private record SnapshotRead(NodeState state, List<CommittedEvent> rows) {
    }
}
