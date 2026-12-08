package edu.inventory.node.recovery;

import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.recovery.InvariantCheckService.CheckResult;
import edu.inventory.node.support.MutableClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.transaction.CannotCreateTransactionException;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InvariantMonitorTest {

    private final MutableClock clock = new MutableClock(Instant.parse("2026-12-03T08:00:00Z"), ZoneOffset.UTC);
    private final InvariantCheckService checkService = mock(InvariantCheckService.class);
    private final InvariantMonitor monitor = new InvariantMonitor(
            new NodeProperties("S1", "PRIMARY", 9101), checkService, clock, true);

    @AfterEach void tearDown() {
        monitor.stop();
    }

    @Test void checksAtStartupAndEvery30SimulatedSecondsWithoutSleep() {
        when(checkService.checkOnce()).thenReturn(new CheckResult(true, "READY", List.of()));

        monitor.start();
        assertTrue(monitor.isRunning());
        verify(checkService, times(1)).checkOnce();

        clock.advance(Duration.ofSeconds(29));
        assertFalse(monitor.runIfDue());
        verify(checkService, times(1)).checkOnce();

        clock.advance(Duration.ofSeconds(1));
        assertTrue(monitor.runIfDue());
        verify(checkService, times(2)).checkOnce();

        clock.advance(Duration.ofSeconds(29));
        assertFalse(monitor.runIfDue());
        clock.advance(Duration.ofSeconds(1));
        assertTrue(monitor.runIfDue());
        verify(checkService, times(3)).checkOnce();

        monitor.stop();
        assertFalse(monitor.isRunning());
    }

    @Test void startupRunsBeforeGrpcServerAndSurvivesTransientDatabaseFailure() {
        assertTrue(monitor.getPhase() < Integer.MAX_VALUE - 100);
        when(checkService.checkOnce())
                .thenThrow(new TransientDataAccessResourceException("db restarting"))
                .thenThrow(new CannotCreateTransactionException("db connection down"))
                .thenReturn(new CheckResult(true, "READY", List.of()));

        monitor.start();
        assertTrue(monitor.isRunning());
        monitor.stop();

        monitor.start();
        assertTrue(monitor.isRunning());

        clock.advance(Duration.ofSeconds(30));
        assertTrue(monitor.runIfDue());
        verify(checkService, times(3)).checkOnce();
    }
}
