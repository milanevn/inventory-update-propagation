package edu.inventory.node.core;

/**
 * Published inside a recovery-start transaction when persisted replication cursors and routes were cleared,
 * so the replication sender resets its in-memory caches after commit and re-queries peer progress via GetStatus.
 */
public record RecoveryDataCleared() {
}
