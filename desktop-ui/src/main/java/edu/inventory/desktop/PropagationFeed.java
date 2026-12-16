package edu.inventory.desktop;

import edu.inventory.desktop.ReplicationLogParser.Entry;
import edu.inventory.desktop.ReplicationLogParser.Kind;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Turns the replication lines of the node logs it follows into readable lines for the window. The time shown is the
 * node's own time of the line. A node that receives a seq later than the first node that received it is shown with
 * that gap ("chậm 5,06 giây so với S2"): on one machine the clocks are the same, so the gap is the real delay of the
 * policy; across machines it depends on how well the clocks agree, so only the node's own times are reliable there.
 */
final class PropagationFeed {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final Locale VI = Locale.forLanguageTag("vi-VN");
    private static final Duration SHOW_GAP_FROM = Duration.ofMillis(100);

    private record Seen(java.time.OffsetDateTime time, String node) { }

    private record SeqKey(long epoch, long seq) { }

    private final Map<String, LogTail> tails = new LinkedHashMap<>();
    private final Map<SeqKey, Seen> firstSeen = new HashMap<>();
    private final ZoneId zone;

    PropagationFeed(Map<String, Path> files) {
        this(files, ZoneId.systemDefault());
    }

    PropagationFeed(Map<String, Path> files, ZoneId zone) {
        files.forEach((node, path) -> tails.put(node, new LogTail(path)));
        this.zone = zone;
    }

    /** True when at least one followed log file exists. */
    boolean anyFileExists() {
        return tails.values().stream().anyMatch(LogTail::exists);
    }

    /** New lines to show, oldest first. */
    List<String> poll() {
        List<Entry> entries = new ArrayList<>();
        for (LogTail tail : tails.values()) {
            for (String line : tail.poll()) {
                ReplicationLogParser.parse(line).ifPresent(entries::add);
            }
        }
        entries.sort(Comparator.comparing(Entry::time));
        List<String> out = new ArrayList<>();
        for (Entry e : entries) {
            describe(e).ifPresent(out::add);
        }
        return out;
    }

    private java.util.Optional<String> describe(Entry e) {
        String at = e.time().atZoneSameInstant(zone).toLocalTime().format(TIME);
        if (e.kind() == Kind.ACKED) {
            // The destination's own log already tells this when the window follows it; show it only when it does not.
            LogTail destination = tails.get(e.peer());
            if (destination != null && destination.exists()) {
                return java.util.Optional.empty();
            }
            String answer = "APPLIED".equals(e.code()) ? e.peer() + " đã áp dụng" : e.peer() + " trả " + e.code();
            return java.util.Optional.of(at + "  ⇢ " + e.node() + " gửi " + seqText(e) + " → " + e.peer() + ": " + answer);
        }
        SeqKey last = new SeqKey(e.epoch(), e.seqTo());
        Seen first = firstSeen.get(last);
        String gap = "";
        if (first == null) {
            if (firstSeen.size() > 10_000) {
                firstSeen.clear();
            }
            firstSeen.put(last, new Seen(e.time(), e.node()));
        } else if (!first.node().equals(e.node())) {
            Duration d = Duration.between(first.time(), e.time());
            if (d.compareTo(SHOW_GAP_FROM) >= 0) {
                gap = String.format(VI, " · chậm %.2f giây so với %s", d.toMillis() / 1000.0, first.node());
            }
        }
        String what = e.seqFrom() == e.seqTo() && e.count() <= 1
                ? "nhận " + seqText(e)
                : "nhận " + e.count() + " sự kiện " + seqText(e);
        return java.util.Optional.of(at + "  ⇢ " + e.node() + " " + what + " từ " + e.peer() + gap);
    }

    private static String seqText(Entry e) {
        return e.seqFrom() == e.seqTo() ? "seq " + e.seqFrom() : "seq " + e.seqFrom() + "–" + e.seqTo();
    }
}
