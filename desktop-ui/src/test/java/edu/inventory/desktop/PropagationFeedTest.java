package edu.inventory.desktop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import edu.inventory.desktop.ReplicationLogParser.Entry;
import edu.inventory.desktop.ReplicationLogParser.Kind;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PropagationFeedTest {
    private static final String PREFIX = "  INFO 1 --- [inventory-node-X] [thread] e.i.n.r.Class                  : ";

    private static String applied(String time, String node, String source, int from, int to, int count) {
        return "2026-12-16T" + time + "+07:00" + PREFIX + "node_id=" + node + " APPLIED source=" + source
                + " epoch=1 seq=" + from + ".." + to + " applied_count=" + count
                + " event_id=aa-bb last_applied_seq=" + to;
    }

    private static String acked(String time, String node, String destination, String code, int from, int to) {
        return "2026-12-16T" + time + "+07:00" + PREFIX + "node_id=" + node + " acked destination=" + destination
                + " code=" + code + " epoch=1 seq=" + from + ".." + to + " event_id=aa-bb request_id=cc-dd";
    }

    private static void append(Path file, String... lines) throws IOException {
        Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    // ---- parser ---------------------------------------------------------------------------------------------

    @Test
    void parsesAnAppliedLineWithItsRangeAndCount() {
        Entry e = ReplicationLogParser.parse(applied("17:35:25.216", "S4", "S2", 15, 16, 2)).orElseThrow();
        assertEquals(Kind.APPLIED, e.kind());
        assertEquals("S4", e.node());
        assertEquals("S2", e.peer());
        assertEquals(15, e.seqFrom());
        assertEquals(16, e.seqTo());
        assertEquals(2, e.count());
        assertEquals(1, e.epoch());
    }

    @Test
    void parsesAnAckedLineWithTheDestinationAnswer() {
        Entry e = ReplicationLogParser.parse(acked("17:35:30.264", "S1", "S3", "APPLIED", 16, 16)).orElseThrow();
        assertEquals(Kind.ACKED, e.kind());
        assertEquals("S1", e.node());
        assertEquals("S3", e.peer());
        assertEquals("APPLIED", e.code());
        assertEquals(1, e.count());
    }

    @Test
    void ignoresOtherLinesAndSurvivesABom() {
        assertTrue(ReplicationLogParser.parse("Started NodeApplication in 5.2 seconds").isEmpty());
        assertTrue(ReplicationLogParser.parse("").isEmpty());
        assertTrue(ReplicationLogParser.parse(null).isEmpty());
        assertTrue(ReplicationLogParser.parse("2026-12-16T17:35:25.216+07:00  INFO 1 --- [x] [y] c : node_id=S2 other text")
                .isEmpty());
        assertTrue(ReplicationLogParser.parse("﻿" + applied("17:35:25.216", "S2", "S1", 7, 7, 1)).isPresent());
    }

    // ---- tail -----------------------------------------------------------------------------------------------

    @Test
    void tailSkipsHistoryThenReturnsOnlyNewCompleteLines(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("s2.log");
        append(file, "old line 1", "old line 2");
        LogTail tail = new LogTail(file);
        assertEquals(List.of(), tail.poll());

        append(file, "new 1");
        Files.writeString(file, "half a li", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        assertEquals(List.of("new 1"), tail.poll());

        Files.writeString(file, "ne é\r\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        assertEquals(List.of("half a line é"), tail.poll());
        assertEquals(List.of(), tail.poll());
    }

    @Test
    void tailReadsAFileThatAppearsLaterFromItsStartAndAfterATruncation(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("s3.log");
        LogTail tail = new LogTail(file);
        assertFalse(tail.exists());
        assertEquals(List.of(), tail.poll());

        append(file, "first", "second");
        assertEquals(List.of("first", "second"), tail.poll());

        Files.writeString(file, "x\n", StandardCharsets.UTF_8);
        assertEquals(List.of("x"), tail.poll());
    }

    // ---- feed -----------------------------------------------------------------------------------------------

    private static Map<String, Path> files(Path dir, String... nodes) {
        Map<String, Path> map = new LinkedHashMap<>();
        for (String n : nodes) {
            map.put(n, dir.resolve(n.toLowerCase() + ".log"));
        }
        return map;
    }

    @Test
    void showsTheDelayOfAReplicaAgainstTheFirstNodeThatReceivedTheSeq(@TempDir Path dir) throws IOException {
        Map<String, Path> files = files(dir, "S1", "S2", "S3", "S4");
        for (Path p : files.values()) {
            Files.writeString(p, "", StandardCharsets.UTF_8);
        }
        PropagationFeed feed = new PropagationFeed(files, ZoneOffset.ofHours(7));
        assertEquals(List.of(), feed.poll());

        append(files.get("S2"), applied("17:35:25.200", "S2", "S1", 16, 16, 1));
        append(files.get("S3"), applied("17:35:30.258", "S3", "S1", 16, 16, 1));
        append(files.get("S4"), applied("17:35:25.216", "S4", "S2", 15, 16, 2));
        append(files.get("S1"), acked("17:35:25.203", "S1", "S2", "APPLIED", 16, 16),
                acked("17:35:30.264", "S1", "S3", "APPLIED", 16, 16));

        List<String> lines = feed.poll();
        assertEquals(List.of(
                "17:35:25.200  ⇢ S2 nhận seq 16 từ S1",
                "17:35:25.216  ⇢ S4 nhận 2 sự kiện seq 15–16 từ S2",
                "17:35:30.258  ⇢ S3 nhận seq 16 từ S1 · chậm 5,06 giây so với S2"), lines);
    }

    @Test
    void showsAckedLinesOnlyForADestinationWhoseLogIsNotFollowed(@TempDir Path dir) throws IOException {
        Map<String, Path> files = files(dir, "S1");
        Files.writeString(files.get("S1"), "", StandardCharsets.UTF_8);
        PropagationFeed feed = new PropagationFeed(files, ZoneOffset.ofHours(7));
        feed.poll();

        append(files.get("S1"), acked("17:35:25.203", "S1", "S2", "APPLIED", 16, 16),
                acked("17:35:26.000", "S1", "S3", "REJECTED", 17, 18));
        assertEquals(List.of(
                "17:35:25.203  ⇢ S1 gửi seq 16 → S2: S2 đã áp dụng",
                "17:35:26.000  ⇢ S1 gửi seq 17–18 → S3: S3 trả REJECTED"), feed.poll());
    }

    @Test
    void reportsWhetherAnyFollowedLogExists(@TempDir Path dir) throws IOException {
        Map<String, Path> files = files(dir, "S1", "S2");
        PropagationFeed feed = new PropagationFeed(files, ZoneOffset.UTC);
        assertFalse(feed.anyFileExists());
        Files.writeString(files.get("S2"), "", StandardCharsets.UTF_8);
        assertTrue(feed.anyFileExists());
    }
}
