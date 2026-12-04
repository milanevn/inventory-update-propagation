package edu.inventory.node.replication;

/**
 * Application event published when replication observes a peer with an epoch newer than this
 * node's durable epoch (via {@code ApplyEvents} {@code STALE_EPOCH}, {@code GetStatus}, or
 * {@code FetchEvents}). The {@code recovery} package listens to step an old primary down to
 * {@code REPLICA} (docs/thiet-ke.md, section 6 "Primary cũ quay lại").
 */
public record StaleEpochDetected(long observedEpoch, String peerId, String source) {

    public StaleEpochDetected {
        if (observedEpoch < 1) {
            throw new IllegalArgumentException("observedEpoch must be >= 1: " + observedEpoch);
        }
    }
}
