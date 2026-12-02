package edu.inventory.node.policy;

import java.util.List;

/** Read-only history of delayed-replication policy changes from the committed event log. */
public interface DelayHistory {

    /**
     * Returns delay changes and invalid policy barriers with {@code seq <= throughSeq}, ordered by seq.
     * Valid changes to parameters other than {@code DELAY_SECONDS} are omitted.
     */
    List<Entry> findThrough(long throughSeq);

    /** A valid delay change, or an invalid policy barrier that prevents later events from being sent. */
    record Entry(long seq, Integer delaySeconds, String error) {
        public Entry {
            if (seq < 1) throw new IllegalArgumentException("seq must be >= 1: " + seq);
            if ((delaySeconds == null) == (error == null)) {
                throw new IllegalArgumentException("exactly one of delaySeconds and error must be set");
            }
        }

        public static Entry delay(long seq, int delaySeconds) {
            return new Entry(seq, delaySeconds, null);
        }

        public static Entry invalid(long seq, String error) {
            return new Entry(seq, null, error);
        }
    }
}
