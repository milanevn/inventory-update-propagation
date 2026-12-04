package edu.inventory.node.recovery;

import edu.inventory.node.config.NodeProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Runs the inventory invariant check at startup (before the gRPC server opens) and every
 * 30 seconds according to the injected {@link Clock} (docs/thiet-ke.md, section 6 "Phục hồi dữ liệu").
 */
@Component
public class InvariantMonitor implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(InvariantMonitor.class);

    static final Duration CHECK_INTERVAL = Duration.ofSeconds(30);
    private static final long POLL_INTERVAL_MS = 1000L;

    private final NodeProperties properties;
    private final InvariantCheckService checkService;
    private final Clock clock;
    private final boolean autoStartup;

    private volatile boolean running;
    private Instant lastCheckedAt;
    private ScheduledExecutorService scheduler;

    @Autowired
    public InvariantMonitor(NodeProperties properties, InvariantCheckService checkService, Clock clock,
                            @Value("${recovery.invariant-check.enabled:true}") boolean autoStartup) {
        this.properties = properties;
        this.checkService = checkService;
        this.clock = clock;
        this.autoStartup = autoStartup;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        lastCheckedAt = clock.instant();
        runCheckSafely("startup");
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "invariant-monitor-" + properties.id());
            thread.setDaemon(true);
            return thread;
        });
        running = true;
        scheduler.scheduleWithFixedDelay(this::runIfDueSafely, POLL_INTERVAL_MS, POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("node_id={} invariant monitor started (interval={} s)", properties.id(), CHECK_INTERVAL.toSeconds());
    }

    /**
     * Runs the invariant check if at least {@link #CHECK_INTERVAL} (30 s) has elapsed on {@link Clock}
     * since the previous check.
     *
     * @return {@code true} if a check was executed
     */
    public synchronized boolean runIfDue() {
        Instant now = clock.instant();
        if (lastCheckedAt != null && Duration.between(lastCheckedAt, now).compareTo(CHECK_INTERVAL) < 0) {
            return false;
        }
        lastCheckedAt = now;
        checkService.checkOnce();
        return true;
    }

    private void runIfDueSafely() {
        if (!running) {
            return;
        }
        try {
            runIfDue();
        } catch (DataAccessException | TransactionException e) {
            if (running) {
                log.warn("node_id={} periodic invariant check skipped: database unavailable ({})",
                        properties.id(), e.getMessage());
            }
        } catch (Exception e) {
            if (running) {
                log.error("node_id={} periodic invariant check failed unexpectedly", properties.id(), e);
            }
        }
    }

    private void runCheckSafely(String phase) {
        try {
            checkService.checkOnce();
        } catch (DataAccessException | TransactionException e) {
            log.warn("node_id={} {} invariant check skipped: database unavailable ({})",
                    properties.id(), phase, e.getMessage());
        }
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        ScheduledExecutorService current = scheduler;
        scheduler = null;
        if (current != null) {
            current.shutdownNow();
            try {
                current.awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /** Runs after {@code NodeRoleInitializer} and before {@code GrpcServerLifecycle} (MAX_VALUE - 100). */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 150;
    }
}
