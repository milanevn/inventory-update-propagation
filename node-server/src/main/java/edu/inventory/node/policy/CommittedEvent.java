package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;

import java.time.Instant;
import java.util.Objects;

/**
 * Committed event from {@code operation_log} paired with the node's own {@code committed_at}
 * timestamp, used by propagation policies to select eligible batches without extending the
 * transport contract.
 */
public record CommittedEvent(EventEnvelope envelope, Instant committedAt) {
    public CommittedEvent {
        Objects.requireNonNull(envelope, "envelope");
        Objects.requireNonNull(committedAt, "committedAt");
    }
}
