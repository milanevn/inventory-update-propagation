package edu.inventory.node.inventory;

/** Where this node is in the history ({@code node_state}), read in the same statement as the data it reports. */
public record NodePosition(long epoch, long lastAppliedSeq, String status) {
}
