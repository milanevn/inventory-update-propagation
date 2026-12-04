package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.policy.DelayHistory.Entry;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Delayed propagation policy for the {@code S1 -> S3} route. */
@Component
public class DelayedReplicationPolicy implements ReplicationPolicy {
    public static final int DEFAULT_DELAY_SECONDS = 5;
    public static final int MAX_EVENTS_PER_BATCH = 100;

    private final DelayHistory delayHistory;
    private final Clock clock;

    public DelayedReplicationPolicy(DelayHistory delayHistory, Clock clock) {
        this.delayHistory = Objects.requireNonNull(delayHistory, "delayHistory");
        this.clock = Objects.requireNonNull(clock, "clock");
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

        long maximumSeq = Long.MIN_VALUE;
        for (CommittedEvent candidate : candidates) {
            if (candidate == null) throw new IllegalArgumentException("candidate must not be null");
            maximumSeq = Math.max(maximumSeq, candidate.envelope().seq());
        }
        List<Entry> history = delayHistory.findThrough(maximumSeq);
        List<CommittedEvent> selected = new ArrayList<>(Math.min(candidates.size(), MAX_EVENTS_PER_BATCH));
        long expectedSeq = afterSeq + 1;
        int delaySeconds = DEFAULT_DELAY_SECONDS;
        int historyIndex = 0;

        for (CommittedEvent candidate : candidates) {
            EventEnvelope event = candidate.envelope();
            if (event.seq() != expectedSeq) break;

            while (historyIndex < history.size() && history.get(historyIndex).seq() <= event.seq()) {
                Entry entry = history.get(historyIndex);
                if (entry.error() != null) return List.copyOf(selected);
                if (entry.seq() == event.seq()) break;
                delaySeconds = entry.delaySeconds();
                historyIndex++;
            }

            if (candidate.committedAt().plusSeconds(delaySeconds).isAfter(now)) break;
            selected.add(candidate);
            if (selected.size() == MAX_EVENTS_PER_BATCH) break;
            expectedSeq++;
        }
        return List.copyOf(selected);
    }

    /** Shared due-event API for replay callers; applies the same contiguous-prefix rule as shipping. */
    public List<CommittedEvent> selectDue(long afterSeq, List<CommittedEvent> candidates, Instant now) {
        return selectBatch(afterSeq, candidates, now);
    }

    /** Uses the injected node clock for replay callers that need the current due prefix. */
    public List<CommittedEvent> selectDueNow(long afterSeq, List<CommittedEvent> candidates) {
        return selectDue(afterSeq, candidates, clock.instant());
    }
}
