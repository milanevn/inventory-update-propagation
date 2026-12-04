package edu.inventory.node.replication;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetryBackoffTest {

    @Test void doublesFrom500MsUpTo30SecondCapWithoutJitter() {
        RetryBackoff backoff = new RetryBackoff(() -> 0.5); // factor = 1.0

        assertEquals(Duration.ofMillis(500), backoff.delayForAttempt(1));
        assertEquals(Duration.ofMillis(1_000), backoff.delayForAttempt(2));
        assertEquals(Duration.ofMillis(2_000), backoff.delayForAttempt(3));
        assertEquals(Duration.ofMillis(4_000), backoff.delayForAttempt(4));
        assertEquals(Duration.ofMillis(8_000), backoff.delayForAttempt(5));
        assertEquals(Duration.ofMillis(16_000), backoff.delayForAttempt(6));
        assertEquals(Duration.ofMillis(30_000), backoff.delayForAttempt(7));
        assertEquals(Duration.ofMillis(30_000), backoff.delayForAttempt(50));
    }

    @Test void appliesPlusMinus20PercentJitter() {
        RetryBackoff low = new RetryBackoff(() -> 0.0);  // factor = 0.8
        RetryBackoff high = new RetryBackoff(() -> 1.0); // factor = 1.2

        assertEquals(Duration.ofMillis(400), low.delayForAttempt(1));
        assertEquals(Duration.ofMillis(600), high.delayForAttempt(1));
        assertEquals(Duration.ofMillis(24_000), low.delayForAttempt(7));
        assertEquals(Duration.ofMillis(36_000), high.delayForAttempt(7));
    }

    @Test void defaultRandomBackoffStaysWithinJitterBounds() {
        RetryBackoff backoff = new RetryBackoff();
        for (int i = 0; i < 50; i++) {
            long ms = backoff.delayForAttempt(1).toMillis();
            assertTrue(ms >= 400 && ms <= 600, "unexpected delay: " + ms);
        }
    }

    @Test void rejectsNonPositiveRetryCount() {
        RetryBackoff backoff = new RetryBackoff(() -> 0.5);
        assertThrows(IllegalArgumentException.class, () -> backoff.delayForAttempt(0));
        assertThrows(IllegalArgumentException.class, () -> backoff.delayForAttempt(-3));
    }
}
