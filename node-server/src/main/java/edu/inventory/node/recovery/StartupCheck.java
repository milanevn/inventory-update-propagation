package edu.inventory.node.recovery;

import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.replication.PeerNodeStatus;
import edu.inventory.node.replication.PeerStatusProbe;
import edu.inventory.node.replication.ReplicationTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Startup check (docs/thiet-ke.md, section 6 "Khởi động an toàn"). Runs after the gRPC server has started, so
 * peers can ask this node's {@code GetStatus} meanwhile, and repeats every second until it can decide. Peers are
 * the other nodes in {@code cluster.peers}, asked through {@link PeerStatusProbe}; one that fails counts as not
 * answering:
 * <ol>
 *   <li>fresh database with {@code NODE_ROLE=PRIMARY} (no role stored): primary only when every peer answers
 *       at {@code seq} 0; as soon as one peer has data, {@code REPLICA} + {@code RESTORING};</li>
 *   <li>stored {@code PRIMARY}: a peer with a higher epoch makes it {@code REPLICA} + {@code QUARANTINED}
 *       (its data is kept for the lost-update listing, then replayed); otherwise it stays primary once at
 *       least one peer has answered;</li>
 *   <li>replica: nothing to check here.</li>
 * </ol>
 * The role is changed under {@code lockForWrite()} and the gate opens only after that transaction commits.
 * Does nothing when the check is disabled (the gate is then open from the start).
 */
@Component
public class StartupCheck implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(StartupCheck.class);

    static final long RETRY_INTERVAL_MS = 1000;

    enum Outcome { WAIT, BECOME_PRIMARY, RESTORE_AS_REPLICA, STEP_DOWN, KEEP }

    private final NodeProperties properties;
    private final boolean enabled;
    private final NodeStateRepository nodeState;
    private final StartupGate gate;
    private final ClusterProperties cluster;
    private final PeerStatusProbe peers;
    private final TransactionTemplate tx;
    private volatile ScheduledExecutorService executor;

    public StartupCheck(NodeProperties properties, StartupCheckProperties startupCheck,
                        NodeStateRepository nodeState, StartupGate gate, ClusterProperties cluster,
                        PeerStatusProbe peers,
                        PlatformTransactionManager transactionManager) {
        this.properties = properties;
        this.enabled = startupCheck.enabled();
        this.nodeState = nodeState;
        this.gate = gate;
        this.cluster = cluster;
        this.peers = peers;
        this.tx = new TransactionTemplate(transactionManager);
    }

    /**
     * Runs one attempt: asks the peers, decides, and if decided changes {@code node_state} and opens the gate.
     *
     * @return {@code true} once the gate is open
     */
    boolean runOnce() {
        if (gate.isOpen()) return true;
        // A replica has nothing to check (step 3), so a slow or failing peer client must not hold its gate.
        Map<String, Optional<PeerNodeStatus>> answers = "REPLICA".equals(nodeState.read().role())
                ? Map.of()
                : askPeers();
        Outcome outcome = Objects.requireNonNull(tx.execute(status -> apply(answers)));
        if (outcome == Outcome.WAIT) {
            log.info("node_id={} startup check waiting for peers: answered={} of {}", properties.id(),
                    answers.values().stream().filter(Optional::isPresent).count(), answers.size());
            return false;
        }
        gate.open();
        log.info("node_id={} startup check done: {}, node_state={}", properties.id(), outcome, nodeState.read());
        return true;
    }

    /** Asks every other node in {@code cluster.peers} once; a peer that fails is an empty answer. */
    private Map<String, Optional<PeerNodeStatus>> askPeers() {
        Map<String, Optional<PeerNodeStatus>> answers = new LinkedHashMap<>();
        for (String peer : new TreeSet<>(cluster.peers().keySet())) {
            if (peer.equalsIgnoreCase(properties.id())) continue;
            try {
                answers.put(peer, Optional.of(peers.getStatus(peer)));
            } catch (ReplicationTransportException error) {
                log.debug("node_id={} peer={} GetStatus did not answer: {}", properties.id(), peer, error.statusCode());
                answers.put(peer, Optional.empty());
            }
        }
        return answers;
    }

    private Outcome apply(Map<String, Optional<PeerNodeStatus>> answers) {
        Outcome outcome = decide(properties.id(), nodeState.lockForWrite(), answers);
        switch (outcome) {
            case BECOME_PRIMARY -> nodeState.assignRole("PRIMARY", "READY");
            case RESTORE_AS_REPLICA -> nodeState.assignRole("REPLICA", "RESTORING");
            case STEP_DOWN -> nodeState.assignRole("REPLICA", "QUARANTINED");
            case WAIT, KEEP -> { }
        }
        return outcome;
    }

    /**
     * Pure decision of section 6 "Khởi động an toàn" from the locked {@code node_state} and the peers' answers.
     * The node's own entry ({@code selfId}) is ignored, and without any peer the node never takes or keeps
     * the primary role on its own.
     */
    static Outcome decide(String selfId, NodeState local, Map<String, Optional<PeerNodeStatus>> answers) {
        if ("REPLICA".equals(local.role())) {
            return Outcome.KEEP;
        }
        List<Optional<PeerNodeStatus>> peers = answers.entrySet().stream()
                .filter(entry -> !entry.getKey().equalsIgnoreCase(selfId))
                .map(Map.Entry::getValue)
                .toList();
        if (peers.isEmpty()) {
            return Outcome.WAIT;
        }
        if (local.role() == null) {
            if (peers.stream().flatMap(Optional::stream).anyMatch(p -> p.lastAppliedSeq() > 0)) {
                return Outcome.RESTORE_AS_REPLICA;
            }
            return peers.stream().allMatch(Optional::isPresent) ? Outcome.BECOME_PRIMARY : Outcome.WAIT;
        }
        if (peers.stream().flatMap(Optional::stream).anyMatch(p -> p.epoch() > local.epoch())) {
            return Outcome.STEP_DOWN;
        }
        return peers.stream().anyMatch(Optional::isPresent) ? Outcome.KEEP : Outcome.WAIT;
    }

    @Override
    public synchronized void start() {
        // Check the configuration, not only the gate: a test may replace the gate with a closed one.
        if (!enabled || gate.isOpen()) return;
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "startup-check-" + properties.id());
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::attempt, 0, RETRY_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("node_id={} startup check started: writes and events are refused until it finishes", properties.id());
    }

    private void attempt() {
        try {
            if (runOnce()) {
                ScheduledExecutorService current = executor;
                if (current != null) current.shutdown();
            }
        } catch (Throwable error) {
            // Catch everything: an escaped Error would cancel the schedule silently and leave the gate closed.
            log.warn("node_id={} startup check attempt failed, retrying: {}", properties.id(), error.toString());
        }
    }

    @Override
    public synchronized void stop() {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    @Override
    public boolean isRunning() {
        return executor != null && !executor.isShutdown();
    }

    /** After {@code GrpcServerLifecycle} (MAX_VALUE - 100): peers can already call this node's GetStatus. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 90;
    }
}
