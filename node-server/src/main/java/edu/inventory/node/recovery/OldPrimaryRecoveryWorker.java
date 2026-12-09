package edu.inventory.node.recovery;

import edu.inventory.node.config.NodeProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Background worker that drives recovery of a stepped-down old primary (logs lost updates, clears
 * local data, replays from the new primary and returns to {@code READY}) without blocking gRPC
 * startup or RPC threads (docs/thiet-ke.md, section 6 "Primary cũ quay lại").
 */
@Component
public class OldPrimaryRecoveryWorker implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(OldPrimaryRecoveryWorker.class);

    static final long POLL_INTERVAL_MS = 500L;

    private final NodeProperties properties;
    private final OldPrimaryRecoveryService recoveryService;
    private final boolean autoStartup;
    private final AtomicBoolean wakePending = new AtomicBoolean(false);
    private volatile boolean running;
    private ScheduledExecutorService scheduler;

    public OldPrimaryRecoveryWorker(NodeProperties properties,
                                    OldPrimaryRecoveryService recoveryService,
                                    @Value("${recovery.old-primary.auto-startup:true}") boolean autoStartup) {
        this.properties = properties;
        this.recoveryService = recoveryService;
        this.autoStartup = autoStartup;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onSteppedDown(OldPrimarySteppedDown event) {
        wakeUp();
    }

    /** Triggers an immediate recovery pass on the background thread (coalesced if already queued). */
    public void wakeUp() {
        ScheduledExecutorService current = scheduler;
        if (!running || current == null || current.isShutdown()) {
            return;
        }
        if (wakePending.compareAndSet(false, true)) {
            current.execute(() -> {
                wakePending.set(false);
                runSafely();
            });
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "old-primary-recovery-" + properties.id());
            thread.setDaemon(true);
            return thread;
        });
        running = true;
        scheduler.scheduleWithFixedDelay(this::runSafely, 0L, POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("node_id={} old-primary recovery worker started (poll={} ms)", properties.id(), POLL_INTERVAL_MS);
    }

    private void runSafely() {
        if (!running) {
            return;
        }
        try {
            recoveryService.recoverOnce();
        } catch (DataAccessException | TransactionException e) {
            if (running) {
                log.warn("node_id={} old-primary recovery pass skipped: database unavailable ({})",
                        properties.id(), e.getMessage());
            }
        } catch (Throwable error) {
            if (running) {
                log.error("node_id={} old-primary recovery pass failed unexpectedly", properties.id(), error);
            }
        }
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        wakePending.set(false);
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

    /** Starts after {@code StartupCheck} (MAX_VALUE - 90) and {@code GrpcServerLifecycle} (MAX_VALUE - 100). */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 45;
    }
}
