package edu.inventory.node.support;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Objects;

/**
 * Simulated clock for tests: time stands still until the test moves it with {@link #advance(Duration)}
 * or {@link #setInstant(Instant)}. Thread-safe, so node threads (e.g. replication workers) see the new
 * time as soon as the test changes it. Install it in an integration test with
 * {@code @TestBean(methodName = ...) Clock clock;} (see {@code NodeIsolationIT}).
 */
public final class MutableClock extends Clock {

    /** Fixed, readable start time so assertions on timestamps are deterministic. */
    public static final Instant DEFAULT_START = Instant.parse("2026-01-01T00:00:00Z");

    private final ZoneId zone;
    private volatile Instant now;

    public MutableClock() {
        this(DEFAULT_START, ZoneOffset.UTC);
    }

    public MutableClock(Instant start, ZoneId zone) {
        this.now = Objects.requireNonNull(start, "start");
        this.zone = Objects.requireNonNull(zone, "zone");
    }

    /** Moves time forward (a negative duration is rejected: the node never sees time go backwards). */
    public synchronized void advance(Duration duration) {
        if (duration.isNegative()) throw new IllegalArgumentException("cannot move the clock backwards: " + duration);
        now = now.plus(duration);
    }

    public synchronized void setInstant(Instant instant) {
        now = Objects.requireNonNull(instant, "instant");
    }

    @Override public Instant instant() { return now; }
    @Override public ZoneId getZone() { return zone; }
    @Override public Clock withZone(ZoneId newZone) {
        throw new UnsupportedOperationException("MutableClock is shared by the whole node; do not derive copies");
    }
}
