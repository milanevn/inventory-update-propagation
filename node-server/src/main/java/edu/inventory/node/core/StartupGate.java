package edu.inventory.node.core;

import edu.inventory.node.config.StartupCheckProperties;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Closed while the startup check runs (docs/thiet-ke.md, section 6 "Khởi động an toàn"): until then
 * {@code ExecuteCommand}, {@code ApplyEvents}, {@code FetchEvents}, {@code UpdatePolicy} and {@code Promote}
 * answer {@code UNAVAILABLE}; {@code GetStatus} still answers.
 *
 * <p>Kept in memory on purpose, not in {@code node_state}: every start must run the check again, so losing
 * the flag on a crash is correct. Opens once and never closes again in the same process. Open from the
 * start when the check is disabled ({@link StartupCheckProperties}).
 */
@Component
public class StartupGate {

    private final AtomicBoolean open;

    public StartupGate(StartupCheckProperties properties) {
        this.open = new AtomicBoolean(!properties.enabled());
    }

    public boolean isOpen() {
        return open.get();
    }

    /**
     * Called by the startup check once it has decided the node's role. The check must change
     * {@code node_state} in a transaction that holds {@code NodeStateRepository.lockForWrite()} and call
     * this only after that transaction has committed; writes check the gate under the same lock, so none
     * of them runs with the role from before the check.
     */
    public void open() {
        open.set(true);
    }

    /** @throws NodeUnavailableException while the startup check has not finished */
    public void requireOpen() {
        if (!open.get()) throw new NodeUnavailableException("node is starting: startup check not finished");
    }
}
