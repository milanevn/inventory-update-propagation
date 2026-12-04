package edu.inventory.node.replication;

import java.util.Locale;

/** Status snapshot returned by a peer's {@code NodeService.GetStatus}. */
public record PeerNodeStatus(String nodeId, String role, long epoch, long lastIssuedSeq,
                             long lastAppliedSeq, String status) {

    public PeerNodeStatus {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId is required");
        }
        if (epoch < 1) {
            throw new IllegalArgumentException("epoch must be >= 1: " + epoch);
        }
        if (lastIssuedSeq < 0 || lastAppliedSeq < 0) {
            throw new IllegalArgumentException("seq counters must be >= 0");
        }
        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException("status is required");
        }
        nodeId = nodeId.trim().toUpperCase(Locale.ROOT);
        role = role == null ? "" : role.trim().toUpperCase(Locale.ROOT);
        status = status.trim().toUpperCase(Locale.ROOT);
    }
}
