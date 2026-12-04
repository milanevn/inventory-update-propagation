package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.PolicyChanged;
import edu.inventory.node.core.PolicyParameter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Selects complete, contiguous S4 batches from committed events and durable policy history. */
@Component
public class BatchReplicationPolicy implements ReplicationPolicy {

    private static final Logger log = LoggerFactory.getLogger(BatchReplicationPolicy.class);
    private static final int DEFAULT_BATCH_SIZE = 3;

    private final PolicyHistoryReader policyHistory;
    private final EventCodec codec;

    public BatchReplicationPolicy(PolicyHistoryReader policyHistory, EventCodec codec) {
        this.policyHistory = Objects.requireNonNull(policyHistory, "policyHistory");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    @Override
    public Set<String> destinationNodeIds() {
        return Set.of("S4");
    }

    @Override
    public List<CommittedEvent> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
        if (afterSeq < 0) {
            throw new IllegalArgumentException("afterSeq must be >= 0: " + afterSeq);
        }
        Objects.requireNonNull(candidates, "candidates");
        Objects.requireNonNull(now, "now");
        if (candidates.isEmpty()) {
            return List.of();
        }

        long maxCandidateSeq = afterSeq;
        for (CommittedEvent candidate : candidates) {
            if (candidate == null) {
                throw new IllegalArgumentException("candidate must not be null");
            }
            long seq = candidate.envelope().seq();
            if (seq <= afterSeq || seq <= maxCandidateSeq) {
                return List.of();
            }
            maxCandidateSeq = seq;
        }

        List<EventEnvelope> policyEvents = policyHistory.findPolicyChangesThrough(maxCandidateSeq);
        Map<Long, EventEnvelope> policiesBySeq = new HashMap<>();
        for (EventEnvelope event : policyEvents) {
            if (event.type() != EventType.POLICY_CHANGE || policiesBySeq.putIfAbsent(event.seq(), event) != null) {
                logPolicyError(event, "policy history reader returned a non-policy or duplicate sequence");
                return List.of();
            }
        }

        long firstBusinessSeq = -1;
        long expectedSeq = afterSeq + 1;
        for (CommittedEvent candidate : candidates) {
            if (candidate.envelope().seq() != expectedSeq) {
                break;
            }
            if (candidate.envelope().type().isBusiness()) {
                firstBusinessSeq = candidate.envelope().seq();
                break;
            }
            expectedSeq++;
        }
        if (firstBusinessSeq < 0) {
            return List.of();
        }

        int batchSize = DEFAULT_BATCH_SIZE;
        for (EventEnvelope policyEvent : policyEvents) {
            if (policyEvent.seq() >= firstBusinessSeq) {
                break;
            }
            PolicyChanged change = decodePolicyChange(policyEvent);
            if (change == null) {
                return List.of();
            }
            if (change.parameter() == PolicyParameter.BATCH_SIZE) {
                batchSize = change.newValue();
            }
        }

        List<CommittedEvent> selected = new ArrayList<>();
        int businessCount = 0;
        expectedSeq = afterSeq + 1;
        for (CommittedEvent candidate : candidates) {
            EventEnvelope event = candidate.envelope();
            if (event.seq() != expectedSeq) {
                return List.of();
            }
            if (event.type() == EventType.POLICY_CHANGE) {
                EventEnvelope policyEvent = policiesBySeq.get(event.seq());
                if (policyEvent == null || !matchesDurablePolicy(event, policyEvent)) {
                    logPolicyError(event, "POLICY_CHANGE candidate does not match durable operation log");
                    return List.of();
                }
                if (decodePolicyChange(policyEvent) == null) {
                    return List.of();
                }
            }
            selected.add(candidate);
            expectedSeq++;
            if (event.type().isBusiness() && ++businessCount == batchSize) {
                return List.copyOf(selected);
            }
        }
        return List.of();
    }

    private PolicyChanged decodePolicyChange(EventEnvelope event) {
        try {
            if (codec.payload(event) instanceof PolicyChanged change) {
                return change;
            }
            logPolicyError(event, "POLICY_CHANGE decoded as an unexpected payload type");
        } catch (RuntimeException exception) {
            logPolicyError(event, exception.getMessage());
        }
        return null;
    }

    private boolean matchesDurablePolicy(EventEnvelope candidate, EventEnvelope stored) {
        if (!candidate.eventId().equals(stored.eventId()) || candidate.epoch() != stored.epoch()
                || candidate.seq() != stored.seq() || candidate.type() != stored.type()
                || !Objects.equals(candidate.requestId(), stored.requestId())
                || candidate.schemaVersion() != stored.schemaVersion()) {
            return false;
        }
        try {
            return codec.payload(candidate).equals(codec.payload(stored));
        } catch (RuntimeException exception) {
            logPolicyError(candidate, exception.getMessage());
            return false;
        }
    }

    private static void logPolicyError(EventEnvelope event, String reason) {
        log.error("Cannot determine S4 batch size: seq={} event_id={} reason={}",
                event.seq(), event.eventId(), reason == null ? "unknown policy payload error" : reason);
    }
}
