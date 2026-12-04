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

/** Delayed propagation policy for the {@code S1 -> S3} route (TV3-02, FR-04). */
@Component
public class DelayedReplicationPolicy implements ReplicationPolicy {
    private static final Logger log = LoggerFactory.getLogger(DelayedReplicationPolicy.class);

    /** Default value seeded by {@code V2__contract_v2.sql}. */
    public static final int DEFAULT_DELAY_SECONDS = 5;

    private final PolicyHistoryReader policyHistory;
    private final EventCodec codec;

    public DelayedReplicationPolicy(PolicyHistoryReader policyHistory, EventCodec codec) {
        this.policyHistory = Objects.requireNonNull(policyHistory, "policyHistory");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    @Override
    public Set<String> destinationNodeIds() {
        return Set.of("S3");
    }

    @Override
    public List<CommittedEvent> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
        if (afterSeq < 0) throw new IllegalArgumentException("afterSeq must be >= 0: " + afterSeq);
        Objects.requireNonNull(candidates, "candidates");
        Objects.requireNonNull(now, "now");
        if (candidates.isEmpty()) return List.of();

        long maximumSeq = afterSeq;
        for (CommittedEvent candidate : candidates) {
            if (candidate == null) throw new IllegalArgumentException("candidate must not be null");
            maximumSeq = Math.max(maximumSeq, candidate.envelope().seq());
        }

        List<EventEnvelope> policyEvents;
        try {
            policyEvents = policyHistory.findPolicyChangesThrough(maximumSeq);
        } catch (RuntimeException exception) {
            log.error("Cannot determine S3 delay: through_seq={} reason={}", maximumSeq,
                    reason(exception));
            return List.of();
        }

        Map<Long, PolicyChanged> changesBySeq = decodePolicyHistory(policyEvents);
        if (changesBySeq == null) return List.of();
        Map<Long, EventEnvelope> eventsBySeq = new HashMap<>();
        for (EventEnvelope policyEvent : policyEvents) {
            eventsBySeq.put(policyEvent.seq(), policyEvent);
        }

        List<CommittedEvent> selected = new ArrayList<>(candidates.size());
        long expectedSeq = afterSeq + 1;
        int delaySeconds = DEFAULT_DELAY_SECONDS;
        int historyIndex = 0;
        for (CommittedEvent candidate : candidates) {
            EventEnvelope event = candidate.envelope();
            if (event.seq() != expectedSeq) break;

            while (historyIndex < policyEvents.size()
                    && policyEvents.get(historyIndex).seq() < event.seq()) {
                PolicyChanged change = changesBySeq.get(policyEvents.get(historyIndex).seq());
                if (change.parameter() == PolicyParameter.DELAY_SECONDS) {
                    delaySeconds = change.newValue();
                }
                historyIndex++;
            }

            if (event.type() == EventType.POLICY_CHANGE) {
                EventEnvelope stored = eventsBySeq.get(event.seq());
                if (stored == null || !matchesDurablePolicy(event, stored)) {
                    logPolicyError(event, "POLICY_CHANGE candidate does not match durable operation log");
                    return List.of();
                }
            }

            if (candidate.committedAt().plusSeconds(delaySeconds).isAfter(now)) break;
            selected.add(candidate);
            expectedSeq++;
        }
        return List.copyOf(selected);
    }

    private Map<Long, PolicyChanged> decodePolicyHistory(List<EventEnvelope> policyEvents) {
        Map<Long, PolicyChanged> changesBySeq = new HashMap<>();
        long previousSeq = 0;
        for (EventEnvelope event : policyEvents) {
            if (event.type() != EventType.POLICY_CHANGE || event.seq() <= previousSeq) {
                logPolicyError(event, "policy history reader returned a non-policy or unordered sequence");
                return null;
            }
            previousSeq = event.seq();
            try {
                if (codec.payload(event) instanceof PolicyChanged change) {
                    changesBySeq.put(event.seq(), change);
                } else {
                    logPolicyError(event, "POLICY_CHANGE decoded as an unexpected payload type");
                    return null;
                }
            } catch (RuntimeException exception) {
                logPolicyError(event, reason(exception));
                return null;
            }
        }
        return changesBySeq;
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
            logPolicyError(candidate, reason(exception));
            return false;
        }
    }

    private static String reason(RuntimeException exception) {
        return exception.getMessage() == null ? exception.getClass().getSimpleName() : exception.getMessage();
    }

    private static void logPolicyError(EventEnvelope event, String reason) {
        log.error("Cannot determine S3 delay: seq={} event_id={} reason={}", event.seq(), event.eventId(), reason);
    }
}
