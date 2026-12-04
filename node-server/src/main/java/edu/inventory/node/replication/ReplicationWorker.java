package edu.inventory.node.replication;

import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventsCommitted;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Background replication worker (docs/thiet-ke.md, section 4 "Giao nhận và retry"):
 * woken immediately after each local commit via {@link EventsCommitted} plus a 500 ms fallback poll.
 *
 * <p>Each destination has its own sending thread, so a destination that is slow or unreachable
 * (an {@code ApplyEvents} call may wait up to its 5-second deadline) never delays the others.
 * A dispatcher thread reads the active destinations on every wake-up or poll and queues at most one
 * pending drain per destination.
 *
 * <p>Starts after {@code GrpcServerLifecycle} and stops before it and the DataSource, so shutdown
 * never races with a closing connection pool.
 */
@Component
public class ReplicationWorker implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(ReplicationWorker.class);

    static final long POLL_INTERVAL_MS = 500;

    private final NodeProperties nodeProperties;
    private final ReplicationSender sender;
    private final boolean autoStartup;
    private final AtomicBoolean dispatchPending = new AtomicBoolean(false);
    private final Map<String, ExecutorService> destinationExecutors = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> drainPending = new ConcurrentHashMap<>();
    private volatile boolean running;
    private ScheduledExecutorService dispatcher;

    public ReplicationWorker(NodeProperties nodeProperties, ReplicationSender sender,
                             @Value("${replication.worker.auto-startup:true}") boolean autoStartup) {
        this.nodeProperties = nodeProperties;
        this.sender = sender;
        this.autoStartup = autoStartup;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onEventsCommitted(EventsCommitted event) {
        wakeUp();
    }

    /** Schedules an immediate dispatch pass (coalesced if one is already queued). */
    public void wakeUp() {
        ScheduledExecutorService current = dispatcher;
        if (!running || current == null || current.isShutdown()) {
            return;
        }
        if (dispatchPending.compareAndSet(false, true)) {
            current.execute(() -> {
                dispatchPending.set(false);
                dispatch();
            });
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        dispatcher = Executors.newSingleThreadScheduledExecutor(
                daemonThreads("replication-dispatcher-" + nodeProperties.id()));
        running = true;
        dispatcher.scheduleWithFixedDelay(this::dispatch, POLL_INTERVAL_MS, POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("node_id={} replication worker started (poll={} ms)", nodeProperties.id(), POLL_INTERVAL_MS);
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        dispatchPending.set(false);
        // Stop the dispatcher first: it is the only thread that queues drains or creates executors.
        ScheduledExecutorService current = dispatcher;
        dispatcher = null;
        if (current != null) {
            current.shutdownNow();
            awaitQuietly(current);
        }
        List<ExecutorService> executors = List.copyOf(destinationExecutors.values());
        destinationExecutors.clear();
        drainPending.clear();
        executors.forEach(ExecutorService::shutdownNow);
        executors.forEach(ReplicationWorker::awaitQuietly);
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

    /**
     * {@code replication.worker.auto-startup} (default {@code true}). Integration tests set it to
     * {@code false} so the worker of a cached Spring context never runs against the shared TEST
     * database while another test class runs; a test that needs the worker calls {@link #start()}.
     */
    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /** Higher than {@code GrpcServerLifecycle} (MAX_VALUE - 100): starts after gRPC, stops before it. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 50;
    }

    /** Runs on the dispatcher thread only. */
    private void dispatch() {
        if (!running) {
            return;
        }
        List<String> destinations;
        try {
            destinations = sender.activeDestinations();
        } catch (DataAccessException error) {
            if (running) {
                log.warn("node_id={} replication worker skipped pass: cannot read node_state ({})",
                        nodeProperties.id(), error.getMessage());
            }
            return;
        } catch (Exception error) {
            if (running) {
                log.error("node_id={} replication worker failed unexpectedly", nodeProperties.id(), error);
            }
            return;
        }
        for (String destination : destinations) {
            queueDrain(destination);
        }
    }

    private void queueDrain(String destination) {
        AtomicBoolean pending = drainPending.computeIfAbsent(destination, ignored -> new AtomicBoolean(false));
        if (!pending.compareAndSet(false, true)) {
            return;
        }
        ExecutorService executor = destinationExecutors.computeIfAbsent(destination, id ->
                Executors.newSingleThreadExecutor(daemonThreads("replication-worker-" + nodeProperties.id() + "-" + id)));
        executor.execute(() -> {
            pending.set(false);
            drainSafely(destination);
        });
    }

    private void drainSafely(String destination) {
        if (!running) {
            return;
        }
        try {
            sender.dispatchDestination(destination);
        } catch (DataAccessException error) {
            if (running) {
                log.warn("node_id={} replication to destination={} skipped pass: database error ({})",
                        nodeProperties.id(), destination, error.getMessage());
            }
        } catch (Exception error) {
            if (running) {
                log.error("node_id={} replication to destination={} failed unexpectedly",
                        nodeProperties.id(), destination, error);
            }
        }
    }

    private static ThreadFactory daemonThreads(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        };
    }

    private static void awaitQuietly(ExecutorService executor) {
        try {
            executor.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
