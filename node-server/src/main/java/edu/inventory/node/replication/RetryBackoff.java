package edu.inventory.node.replication;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;

/**
 * Exponential backoff with ±20% jitter for persistent replication retries (docs/thiet-ke.md,
 * section 4 "Giao nhận và retry"): starts at 500 ms, doubles on each consecutive failure, caps
 * the base delay at 30 s, then applies ±20% jitter.
 */
@Component
public class RetryBackoff {

    public static final long INITIAL_DELAY_MS = 500L;
    public static final long MAX_DELAY_MS = 30_000L;
    public static final double JITTER_RATIO = 0.2;

    private final DoubleSupplier jitterUnit;

    public RetryBackoff() {
        this(() -> ThreadLocalRandom.current().nextDouble());
    }

    RetryBackoff(DoubleSupplier jitterUnit) {
        this.jitterUnit = Objects.requireNonNull(jitterUnit, "jitterUnit");
    }

    /**
     * Computes the delay before the next retry after {@code retryCount} consecutive failures
     * ({@code retryCount >= 1}).
     */
    public Duration delayForAttempt(int retryCount) {
        if (retryCount < 1) {
            throw new IllegalArgumentException("retryCount must be >= 1: " + retryCount);
        }
        int shift = Math.min(retryCount - 1, 20);
        long baseMs = Math.min(INITIAL_DELAY_MS << shift, MAX_DELAY_MS);
        double unit = jitterUnit.getAsDouble();
        if (Double.isNaN(unit) || unit < 0.0 || unit > 1.0) {
            throw new IllegalStateException("jitterUnit must return a value in [0.0, 1.0]: " + unit);
        }
        double factor = (1.0 - JITTER_RATIO) + (2.0 * JITTER_RATIO * unit);
        long delayMs = Math.max(1L, Math.round(baseMs * factor));
        return Duration.ofMillis(delayMs);
    }
}
