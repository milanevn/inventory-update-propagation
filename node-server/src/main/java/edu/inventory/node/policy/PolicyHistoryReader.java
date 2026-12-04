package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;

import java.util.List;

/** Reads policy events from the durable operation log. */
public interface PolicyHistoryReader {

    /** Returns POLICY_CHANGE events at or before {@code throughSeq}, ordered by sequence. */
    List<EventEnvelope> findPolicyChangesThrough(long throughSeq);
}
