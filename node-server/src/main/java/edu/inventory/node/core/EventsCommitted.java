package edu.inventory.node.core;

/**
 * Signal that events up to {@code lastSeq} were written to {@code operation_log}. Published inside the
 * write transaction; the send worker listens with
 * {@code @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)}, so it wakes only after the
 * commit and a rolled-back transaction wakes nobody (docs/thiet-ke.md, section 4 "Ghi tại primary").
 */
public record EventsCommitted(long lastSeq) {
    public EventsCommitted {
        if (lastSeq < 1) throw new IllegalArgumentException("lastSeq must be >= 1: " + lastSeq);
    }
}
