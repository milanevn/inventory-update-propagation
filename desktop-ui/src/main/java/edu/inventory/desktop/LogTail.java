package edu.inventory.desktop;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Follows the end of a text file another process is writing (a node's log). It starts at the end of a file that
 * already exists, so history from before the window opened is not replayed; a file that appears later is read from its
 * start; a file that shrinks (the node was restarted and truncated it) is read again from its start. Only complete
 * lines are returned.
 */
final class LogTail {
    private static final int MAX_BYTES_PER_POLL = 1 << 20;

    private final Path file;
    private boolean started;
    private long position;
    private byte[] pending = new byte[0];

    LogTail(Path file) {
        this.file = file;
    }

    boolean exists() {
        return Files.isRegularFile(file);
    }

    /** New complete lines since the previous call; empty when the file is missing or unreadable. */
    List<String> poll() {
        List<String> lines = new ArrayList<>();
        try {
            if (!exists()) {
                started = true;
                position = 0;
                pending = new byte[0];
                return lines;
            }
            long size = Files.size(file);
            if (!started) {
                started = true;
                position = size;
                return lines;
            }
            if (size < position) {
                position = 0;
                pending = new byte[0];
            }
            if (size == position) {
                return lines;
            }
            int toRead = (int) Math.min(size - position, MAX_BYTES_PER_POLL);
            byte[] chunk = new byte[toRead];
            try (RandomAccessFile in = new RandomAccessFile(file.toFile(), "r")) {
                in.seek(position);
                in.readFully(chunk);
            }
            position += toRead;
            ByteArrayOutputStream all = new ByteArrayOutputStream(pending.length + chunk.length);
            all.write(pending);
            all.write(chunk);
            byte[] bytes = all.toByteArray();
            int start = 0;
            for (int i = 0; i < bytes.length; i++) {
                if (bytes[i] == '\n') {
                    int end = i > start && bytes[i - 1] == '\r' ? i - 1 : i;
                    lines.add(new String(bytes, start, end - start, StandardCharsets.UTF_8));
                    start = i + 1;
                }
            }
            pending = java.util.Arrays.copyOfRange(bytes, start, bytes.length);
        } catch (IOException e) {
            // The node may be rotating or restarting the file; try again at the next poll.
        }
        return lines;
    }
}
