package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;

/**
 * An event of an incoming batch could not be applied to this replica's current data (product missing
 * or already present, not enough stock, or a seq, event, voucher or request already stored): the
 * replica diverged from its source (docs/thiet-ke.md, section 3 "Dinh dang JSON" and section 4
 * "Ap dung tai replica"). Thrown inside the apply transaction so the whole batch rolls back.
 */
class ReplicaDivergedException extends RuntimeException {
    private final transient EventEnvelope event;

    ReplicaDivergedException(EventEnvelope event, RuntimeException cause) {
        super("Cannot apply seq " + event.seq() + " to current replica data: " + cause.getMessage(), cause);
        this.event = event;
    }

    EventEnvelope event() {
        return event;
    }
}
