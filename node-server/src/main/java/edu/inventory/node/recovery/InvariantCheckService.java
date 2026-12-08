package edu.inventory.node.recovery;

import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Objects;

/**
 * Verifies the inventory invariant on a {@code REPEATABLE READ} read-only snapshot and transitions
 * a {@code READY} node to {@code QUARANTINED} if any violation is detected (docs/thiet-ke.md, section 6).
 */
@Service
public class InvariantCheckService {
    private static final Logger log = LoggerFactory.getLogger(InvariantCheckService.class);

    private final NodeProperties properties;
    private final NodeStateRepository nodeState;
    private final InvariantRepository repository;
    private final TransactionTemplate snapshotReadTx;
    private final TransactionTemplate quarantineWriteTx;

    public InvariantCheckService(NodeProperties properties, NodeStateRepository nodeState,
                                 InvariantRepository repository, PlatformTransactionManager transactionManager) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.repository = repository;

        this.snapshotReadTx = new TransactionTemplate(transactionManager);
        this.snapshotReadTx.setReadOnly(true);
        this.snapshotReadTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);

        this.quarantineWriteTx = new TransactionTemplate(transactionManager);
    }

    /** Returns all invariant violations visible in a single {@code REPEATABLE READ} snapshot. */
    public List<InvariantViolation> findViolations() {
        return Objects.requireNonNull(snapshotReadTx.execute(status -> repository.findViolations()));
    }

    /**
     * Checks the invariant when the node is {@code READY} and transitions it to {@code QUARANTINED}
     * if a violation persists under the {@code node_state} write lock.
     */
    public CheckResult checkOnce() {
        NodeState current = nodeState.read();
        if (!"READY".equals(current.status())) {
            return new CheckResult(false, current.status(), List.of());
        }
        List<InvariantViolation> violations = findViolations();
        if (violations.isEmpty()) {
            return new CheckResult(true, "READY", List.of());
        }
        return Objects.requireNonNull(quarantineWriteTx.execute(status -> {
            NodeState locked = nodeState.lockForWrite();
            if (!"READY".equals(locked.status())) {
                return new CheckResult(false, locked.status(), List.of());
            }
            List<InvariantViolation> confirmed = repository.findViolations();
            if (confirmed.isEmpty()) {
                return new CheckResult(true, "READY", List.of());
            }
            nodeState.markQuarantined();
            log.error("node_id={} invariant check failed; quarantined node violations={}",
                    properties.id(), confirmed);
            return new CheckResult(false, "QUARANTINED", List.copyOf(confirmed));
        }));
    }

    public record CheckResult(boolean valid, String status, List<InvariantViolation> violations) {
    }
}
