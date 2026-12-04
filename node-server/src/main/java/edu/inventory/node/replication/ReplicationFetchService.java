package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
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
 * requester's {@link ReplicationPolicy} selects from the read events, exactly as the sender does.
 * A requester without a policy gets no events. When the policy holds events back,
 * {@code high_watermark_seq} is the last returned seq (or {@code after_seq}), so the requester sees
 * itself caught up as far as its rule allows; the rest arrives through normal sending later.
 * Like the sender, this assumes one S4 batch fits in {@code limit} events.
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
    private final TransactionTemplate readOnlyTx;

    public ReplicationFetchService(NodeProperties nodeProperties, NodeStateRepository nodeState,
                                   ReplicationLogRepository logRepository, ReplicationPolicyRegistry policies,
                                   Clock clock, ApplicationEventPublisher publisher,
                                   PlatformTransactionManager transactionManager) {
        this.nodeProperties = nodeProperties;
        this.nodeState = nodeState;
        this.logRepository = logRepository;
        this.policies = policies;
        this.clock = clock;
        this.publisher = publisher;
        this.readOnlyTx = new TransactionTemplate(transactionManager);
        this.readOnlyTx.setReadOnly(true);
    }

    /**
     * Reads committed events with {@code seq > afterSeq} (up to {@code limit} in {@code 1..500}) and
     * returns the prefix the requester's policy selects.
     *
     * @throws IllegalArgumentException if arguments are outside contract bounds
     * @throws NodeUnavailableException if this node is {@code QUARANTINED} or {@code RESTORING}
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

        List<CommittedEvent> selected = policy.get().selectBatch(afterSeq, rows, clock.instant());
        if (!selected.isEmpty() && selected.get(0).envelope().seq() != afterSeq + 1) {
            log.error("node_id={} policy for requester={} returned seq={} but after_seq={}; returning no events",
                    nodeProperties.id(), requester, selected.get(0).envelope().seq(), afterSeq);
            return new FetchResult(List.of(), afterSeq);
        }

        List<EventEnvelope> events = selected.stream().map(CommittedEvent::envelope).toList();
        long highWatermark = selected.size() == rows.size()
                ? state.lastAppliedSeq()
                : (events.isEmpty() ? afterSeq : events.get(events.size() - 1).seq());
        log.debug("node_id={} FetchEvents requester={} epoch={} after_seq={} returned={}/{} high_watermark={}{}",
                nodeProperties.id(), requester, state.epoch(), afterSeq, events.size(), rows.size(), highWatermark,
                events.isEmpty() ? "" : " seq=" + events.get(0).seq() + ".." + events.get(events.size() - 1).seq()
                        + " event_id=" + events.get(0).eventId());
        return new FetchResult(events, highWatermark);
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
