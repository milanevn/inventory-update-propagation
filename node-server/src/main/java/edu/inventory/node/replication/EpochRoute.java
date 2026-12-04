package edu.inventory.node.replication;

import java.util.Locale;

/**
 * Routing data of an epoch that the sender needs: its {@code start_seq} (seq of {@code EPOCH_START})
 * and the source of S4, read from {@code epoch_history}; epoch 1 has the built-in
 * {@link #EPOCH_ONE} (start_seq 1, S4 source S2; docs/thiet-ke.md, sections 3 and 4).
 */
public record EpochRoute(long epoch, long startSeq, String s4SourceNodeId) {

    public static final EpochRoute EPOCH_ONE = new EpochRoute(1L, 1L, "S2");

    public EpochRoute {
        if (epoch < 1) {
            throw new IllegalArgumentException("epoch must be >= 1: " + epoch);
        }
        if (startSeq < 1) {
            throw new IllegalArgumentException("startSeq must be >= 1: " + startSeq);
        }
        if (s4SourceNodeId == null || s4SourceNodeId.isBlank()) {
            throw new IllegalArgumentException("s4SourceNodeId is required");
        }
        s4SourceNodeId = s4SourceNodeId.trim().toUpperCase(Locale.ROOT);
    }
}
