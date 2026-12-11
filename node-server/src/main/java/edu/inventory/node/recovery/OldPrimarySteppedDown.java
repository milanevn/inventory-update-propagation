package edu.inventory.node.recovery;

/**
 * Published after a running primary steps down to {@code REPLICA} ({@code QUARANTINED}) upon
 * observing a higher epoch, so {@link OldPrimaryRecoveryWorker} wakes up immediately.
 */
record OldPrimarySteppedDown(long previousEpoch, long observedEpoch) {
}
