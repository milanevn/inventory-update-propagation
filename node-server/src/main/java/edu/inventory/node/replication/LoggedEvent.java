package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;

import java.time.Instant;
import java.util.Objects;

/**
 * Event read from {@code operation_log} together with this node's {@code committed_at} timestamp
 * (used by route policies such as S3 delay without adding primary timestamps to the wire protocol).
 */
public record LoggedEvent(EventEnvelope envelope, Instant committedAt) {
    public LoggedEvent {
        Objects.requireNonNull(envelope, "envelope");
        Objects.requireNonNull(committedAt, "committedAt");
    }
}
