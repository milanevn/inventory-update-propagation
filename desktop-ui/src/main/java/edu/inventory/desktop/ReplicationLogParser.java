package edu.inventory.desktop;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads the two replication lines a node writes to its log (docs/thiet-ke.md, decision on replication logging: every
 * line carries {@code seq} and {@code event_id}). Any other line is ignored, so a change elsewhere in the log cannot
 * break the window.
 *
 * <pre>
 * ... : node_id=S3 APPLIED source=S1 epoch=1 seq=16..16 applied_count=1 event_id=... last_applied_seq=16
 * ... : node_id=S1 acked destination=S3 code=APPLIED epoch=1 seq=16..16 event_id=... request_id=...
 * </pre>
 */
final class ReplicationLogParser {

    enum Kind {
        /** The node itself applied events it received (written by the receiver). */
        APPLIED,
        /** The node got the answer of a destination it sent events to (written by the sender). */
        ACKED
    }

    /**
     * @param node  node that wrote the line
     * @param peer  APPLIED: the source it received from; ACKED: the destination it sent to
     * @param code  APPLIED for an applied line; the destination's answer code for an acked line
     * @param count number of events applied (APPLIED), else the size of the seq range
     */
    record Entry(OffsetDateTime time, String node, Kind kind, String peer, String code, long epoch,
                 long seqFrom, long seqTo, long count) { }

    private static final Pattern HEAD = Pattern.compile("^\\uFEFF?(\\d{4}-\\d{2}-\\d{2}T\\S+)\\s.*?: node_id=(S\\d)\\s(.*)$");
    private static final Pattern APPLIED = Pattern.compile(
            "^APPLIED source=(S\\d) epoch=(\\d+) seq=(\\d+)\\.\\.(\\d+) applied_count=(\\d+)\\b.*$");
    private static final Pattern ACKED = Pattern.compile(
            "^acked destination=(S\\d) code=(\\w+) epoch=(\\d+) seq=(\\d+)\\.\\.(\\d+)\\b.*$");

    private ReplicationLogParser() {
    }

    static Optional<Entry> parse(String line) {
        if (line == null) {
            return Optional.empty();
        }
        Matcher head = HEAD.matcher(line);
        if (!head.matches()) {
            return Optional.empty();
        }
        OffsetDateTime time;
        try {
            time = OffsetDateTime.parse(head.group(1));
        } catch (DateTimeParseException e) {
            return Optional.empty();
        }
        String node = head.group(2);
        String rest = head.group(3);
        Matcher applied = APPLIED.matcher(rest);
        if (applied.matches()) {
            return Optional.of(new Entry(time, node, Kind.APPLIED, applied.group(1), "APPLIED",
                    Long.parseLong(applied.group(2)), Long.parseLong(applied.group(3)),
                    Long.parseLong(applied.group(4)), Long.parseLong(applied.group(5))));
        }
        Matcher acked = ACKED.matcher(rest);
        if (acked.matches()) {
            long from = Long.parseLong(acked.group(4));
            long to = Long.parseLong(acked.group(5));
            return Optional.of(new Entry(time, node, Kind.ACKED, acked.group(1), acked.group(2),
                    Long.parseLong(acked.group(3)), from, to, to - from + 1));
        }
        return Optional.empty();
    }
}
