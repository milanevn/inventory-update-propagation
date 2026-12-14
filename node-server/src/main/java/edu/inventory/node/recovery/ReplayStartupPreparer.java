package edu.inventory.node.recovery;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Transitions a {@code REPLICA} starting with {@code last_applied_seq = 0} into {@code RESTORING}
 * before {@code InvariantMonitor} and {@code GrpcServerLifecycle} start, so {@code GetStatus} reports
 * {@code RESTORING} from the moment the gRPC server opens and reads/events stay blocked until replay
 * completes (docs/thiet-ke.md, section 6, decision 16).
 */
@Component
public class ReplayStartupPreparer implements SmartLifecycle {

    private final ReplayService replayService;
    private final boolean autoStartup;
    private volatile boolean running;

    public ReplayStartupPreparer(ReplayService replayService,
                                 @Value("${recovery.replay.auto-startup:true}") boolean autoStartup) {
        this.replayService = replayService;
        this.autoStartup = autoStartup;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        replayService.prepareStartupReplica();
        running = true;
    }

    @Override
    public synchronized void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /** Runs after {@code NodeRoleInitializer} and before {@code InvariantMonitor} (MAX_VALUE - 150). */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 160;
    }
}
