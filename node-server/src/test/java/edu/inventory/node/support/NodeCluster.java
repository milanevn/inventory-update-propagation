package edu.inventory.node.support;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.node.InventoryNodeApplication;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import org.flywaydb.core.Flyway;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/**
 * Runs 2..4 real nodes, each in its own Spring context, inside the test JVM, so scenarios that need
 * several nodes (propagation, resend, S3 delay, S4 batch) can be written as ITs run by {@code mvnw verify}.
 * {@code MultiNodeClusterIT} is the example; S3 delay and S4 batch have no test yet.
 *
 * <ul>
 *   <li>Node {@code Sn} uses database {@code inventory_sn} on the TEST instance (created if missing,
 *       wiped by Flyway {@code clean} in {@link #start}). The single-node database of
 *       {@link AbstractNodeIT} is never touched.</li>
 *   <li>Each node gets a free gRPC port ({@code AbstractNodeIT.freePort()}), fixed for the life of the
 *       cluster so {@link #restart} keeps it; if a port is taken before its node binds it, {@link #start}
 *       starts the cluster again on new ports (at most {@value #START_ATTEMPTS} attempts);
 *       {@code cluster.peers} point to the nodes of this cluster, and a node not in the cluster to
 *       {@link AbstractNodeIT#UNREACHABLE_PEER}.</li>
 *   <li>Roles follow epoch 1 of the design: {@code S1} is PRIMARY, the others REPLICA. The replication
 *       worker runs as in production. The startup check is off, so nodes take writes and events at once.</li>
 *   <li>All nodes share one {@link MutableClock}: time stands still until the test calls
 *       {@code clock().advance(...)}.</li>
 *   <li>Each node's connection pool is capped at {@code AbstractNodeIT.IT_POOL_SIZE}, like a cached
 *       context of {@link AbstractNodeIT}: those keep their pools open in the same JVM, and TEST allows
 *       100 connections. Hikari opens the whole pool up front, so the default of 10 would hold 40
 *       connections for a 4-node cluster.</li>
 *   <li>Missing TEST database: skipped locally, fails on CI (same rule as {@link AbstractNodeIT}).</li>
 * </ul>
 *
 * A test class creates a fresh cluster per test and closes it afterwards, for example with
 * {@code try (NodeCluster cluster = NodeCluster.start("S1", "S2")) { ... }}. {@link #stop} closes a
 * node's Spring context (a clean stop); a real crash or network cut is still checked by E2E scripts.
 */
public final class NodeCluster implements AutoCloseable {

    /** Default wait for propagation; generous so a slow CI runner does not fail the build. */
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(20);

    private static final String PRIMARY_NODE = "S1";
    private static final List<String> ALL_NODES = List.of("S1", "S2", "S3", "S4");
    private static final int START_ATTEMPTS = 3;

    private final MutableClock clock = new MutableClock();
    private final Map<String, Integer> ports = new LinkedHashMap<>();
    private final Map<String, ConfigurableApplicationContext> contexts = new LinkedHashMap<>();
    private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();

    private NodeCluster(List<String> nodeIds) {
        for (String id : nodeIds) {
            ports.put(id, AbstractNodeIT.freePort());
        }
    }

    /**
     * Wipes the databases of {@code nodeIds}, then starts the nodes in the given order and returns when
     * every node's gRPC server is listening. {@code S1} must be one of them.
     */
    public static NodeCluster start(String... nodeIds) {
        AbstractNodeIT.requireTestDatabase();
        List<String> ids = normalise(nodeIds);
        for (int attempt = 1; ; attempt++) {
            try {
                return startOnce(ids);
            } catch (RuntimeException e) {
                // A node binds its port only when its context has started, seconds after freePort()
                // checked it; if another process took it meanwhile, start over on new ports (peers
                // already started point to the old one, so the whole cluster is restarted).
                if (attempt >= START_ATTEMPTS || !isPortInUse(e)) {
                    throw e;
                }
                LoggerFactory.getLogger(NodeCluster.class)
                        .warn("gRPC port taken while starting cluster {} (attempt {}), retrying on new ports",
                                ids, attempt, e);
            }
        }
    }

    /** True if {@code GrpcServerLifecycle} could not bind its port somewhere in the cause chain. */
    static boolean isPortInUse(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().startsWith("Cannot bind gRPC port")) {
                return true;
            }
        }
        return false;
    }

    private static NodeCluster startOnce(List<String> ids) {
        NodeCluster cluster = new NodeCluster(ids);
        try {
            for (String id : ids) {
                prepareDatabase(id);
            }
            for (String id : ids) {
                cluster.startNode(id);
            }
            for (String id : ids) {
                cluster.awaitReady(id);
            }
            return cluster;
        } catch (RuntimeException e) {
            try {
                cluster.close();
            } catch (RuntimeException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    /** The clock of every node in this cluster. */
    public MutableClock clock() {
        return clock;
    }

    public int grpcPort(String nodeId) {
        return ports.get(known(nodeId));
    }

    /** A bean of a running node, for example its {@code JdbcTemplate} to check a table. */
    public <T> T bean(String nodeId, Class<T> type) {
        return context(nodeId).getBean(type);
    }

    public JdbcTemplate jdbc(String nodeId) {
        return bean(nodeId, JdbcTemplate.class);
    }

    /** Sends a command to the primary {@code S1}. */
    public CommandReply execute(CommandRequest request) {
        return execute(PRIMARY_NODE, request);
    }

    public CommandReply execute(String nodeId, CommandRequest request) {
        return InventoryServiceGrpc.newBlockingStub(channel(nodeId))
                .withDeadlineAfter(5, TimeUnit.SECONDS)
                .executeCommand(request);
    }

    public NodeStatusReply status(String nodeId) {
        return NodeServiceGrpc.newBlockingStub(channel(nodeId))
                .withDeadlineAfter(3, TimeUnit.SECONDS)
                .getStatus(NodeStatusRequest.getDefaultInstance());
    }

    public InventoryReply inventory(String nodeId, String productCode) {
        return InventoryServiceGrpc.newBlockingStub(channel(nodeId))
                .withDeadlineAfter(3, TimeUnit.SECONDS)
                .getInventory(InventoryQuery.newBuilder().setProductCode(productCode).build());
    }

    /** Waits until {@code nodeId} reports {@code last_applied_seq >= seq} via GetStatus. */
    public NodeStatusReply awaitLastAppliedSeq(String nodeId, long seq) {
        return awaitLastAppliedSeq(nodeId, seq, DEFAULT_TIMEOUT);
    }

    public NodeStatusReply awaitReady(String nodeId) {
        return awaitReady(nodeId, DEFAULT_TIMEOUT);
    }

    public NodeStatusReply awaitReady(String nodeId, Duration timeout) {
        return await("READY on " + nodeId)
                .atMost(timeout)
                .pollInterval(Duration.ofMillis(20))
                .ignoreException(StatusRuntimeException.class)
                .until(() -> status(nodeId), reply -> "READY".equals(reply.getStatus()));
    }

    public NodeStatusReply awaitLastAppliedSeq(String nodeId, long seq, Duration timeout) {
        return await("last_applied_seq >= " + seq + " on " + nodeId)
                .atMost(timeout)
                .pollInterval(Duration.ofMillis(50))
                .ignoreException(StatusRuntimeException.class)
                .until(() -> status(nodeId), reply -> reply.getLastAppliedSeq() >= seq);
    }

    /** Closes the node's Spring context; its database, port and peers' view of it are kept. */
    public void stop(String nodeId) {
        String id = known(nodeId);
        ManagedChannel channel = channels.remove(id);
        if (channel != null) {
            shutdown(channel);
        }
        ConfigurableApplicationContext context = contexts.remove(id);
        if (context != null) {
            context.close();
        }
    }

    /** Starts a stopped node again on the same port and database (no Flyway clean). */
    public void restart(String nodeId) {
        restart(nodeId, false);
    }

    /**
     * Starts a stopped node again on the same port and database, optionally enabling the safe startup
     * check ({@code node.startup-check.enabled}) so a stored primary checks peer epochs before opening.
     */
    public void restart(String nodeId, boolean startupCheckEnabled) {
        String id = known(nodeId);
        if (contexts.containsKey(id)) {
            throw new IllegalStateException(id + " is running; stop it first");
        }
        startNode(id, startupCheckEnabled);
    }

    /** Wipes a stopped node's database (Flyway clean) to simulate database loss before {@link #restart}. */
    public void wipeDatabase(String nodeId) {
        String id = known(nodeId);
        if (contexts.containsKey(id)) {
            throw new IllegalStateException(id + " is running; stop it before wiping its database");
        }
        prepareDatabase(id);
    }

    /**
     * Stops every node: replicas in reverse start order, then the primary {@code S1} last, whatever order
     * the nodes were started or restarted in. A node that fails to stop does not keep the others running:
     * every node is stopped, then the first failure is thrown with the later ones suppressed.
     */
    @Override
    public void close() {
        RuntimeException failure = null;
        for (String id : stopOrder(contexts.keySet())) {
            try {
                stop(id);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /** Running nodes in reverse start order, with the primary moved to the end. */
    static List<String> stopOrder(Collection<String> runningInStartOrder) {
        List<String> order = new ArrayList<>(runningInStartOrder);
        Collections.reverse(order);
        if (order.remove(PRIMARY_NODE)) {
            order.add(PRIMARY_NODE);
        }
        return order;
    }

    public static CommandRequest createProduct(String productCode, String productName) {
        return command(OperationType.CREATE_PRODUCT).setProductCode(productCode)
                .setProductName(productName).setUnit("pcs").build();
    }

    public static CommandRequest stockIn(String productCode, long quantity) {
        return command(OperationType.STOCK_IN).setProductCode(productCode).setQuantity(quantity).build();
    }

    public static CommandRequest stockOut(String productCode, long quantity) {
        return command(OperationType.STOCK_OUT).setProductCode(productCode).setQuantity(quantity).build();
    }

    private static CommandRequest.Builder command(OperationType operation) {
        return CommandRequest.newBuilder().setRequestId(UUID.randomUUID().toString()).setOperation(operation);
    }

    private void startNode(String id) {
        startNode(id, false);
    }

    private void startNode(String id, boolean startupCheckEnabled) {
        List<String> args = new ArrayList<>(List.of(
                "--spring.datasource.url=" + AbstractNodeIT.databaseUrl(databaseName(id)),
                "--spring.datasource.username=" + AbstractNodeIT.DB_USER,
                "--spring.datasource.password=" + AbstractNodeIT.DB_PASSWORD,
                "--spring.datasource.hikari.maximum-pool-size=" + AbstractNodeIT.IT_POOL_SIZE,
                "--spring.main.banner-mode=off",
                // Logging is shared by the JVM: the [inventory-node-Sn] tag would name the last node
                // started, not the one logging. Replication logs carry node_id= themselves.
                "--logging.include-application-name=false",
                "--node.id=" + id,
                "--node.role=" + (PRIMARY_NODE.equals(id) ? "PRIMARY" : "REPLICA"),
                "--node.grpc-port=" + ports.get(id),
                // Safe startup off by default, as in AbstractNodeIT: a fresh S1 would wait for every peer.
                "--node.startup-check.enabled=" + startupCheckEnabled));
        for (String peer : ALL_NODES) {
            Integer port = ports.get(peer);
            String address = port == null ? AbstractNodeIT.UNREACHABLE_PEER : "localhost:" + port;
            args.add("--cluster.peers." + peer.toLowerCase(Locale.ROOT) + "=" + address);
        }
        // Command-line arguments outrank application.yml and environment variables such as NODE_ID.
        ConfigurableApplicationContext context = new SpringApplicationBuilder(InventoryNodeApplication.class)
                .registerShutdownHook(false)
                .initializers(ctx -> ctx.addBeanFactoryPostProcessor(sharedClock()))
                .run(args.toArray(String[]::new));
        contexts.put(id, context);
    }

    /** Replaces the node's {@code clock} bean (from {@code ClockConfig}) with the cluster's clock. */
    private BeanFactoryPostProcessor sharedClock() {
        return beanFactory -> {
            ((BeanDefinitionRegistry) beanFactory).removeBeanDefinition("clock");
            beanFactory.registerSingleton("clock", (Clock) clock);
        };
    }

    private ConfigurableApplicationContext context(String nodeId) {
        String id = known(nodeId);
        ConfigurableApplicationContext context = contexts.get(id);
        if (context == null) {
            throw new IllegalStateException(id + " is stopped");
        }
        return context;
    }

    private ManagedChannel channel(String nodeId) {
        String id = known(nodeId);
        return channels.computeIfAbsent(id, ignored ->
                TestChannels.local(ports.get(id)));
    }

    private String known(String nodeId) {
        String id = nodeId.trim().toUpperCase(Locale.ROOT);
        if (!ports.containsKey(id)) {
            throw new IllegalArgumentException(id + " is not part of this cluster " + ports.keySet());
        }
        return id;
    }

    private static List<String> normalise(String... nodeIds) {
        List<String> ids = new ArrayList<>();
        for (String nodeId : nodeIds) {
            String id = nodeId.trim().toUpperCase(Locale.ROOT);
            if (!ALL_NODES.contains(id) || ids.contains(id)) {
                throw new IllegalArgumentException("node ids must be distinct values of " + ALL_NODES + ": "
                        + List.of(nodeIds));
            }
            ids.add(id);
        }
        if (ids.size() < 2 || !ids.contains(PRIMARY_NODE)) {
            throw new IllegalArgumentException("a cluster needs S1 and at least one more node: " + ids);
        }
        return ids;
    }

    private static String databaseName(String nodeId) {
        return "inventory_" + nodeId.toLowerCase(Locale.ROOT);
    }

    /** Creates {@code inventory_sn} on the TEST instance if missing, then empties it with Flyway clean. */
    private static void prepareDatabase(String nodeId) {
        String name = databaseName(nodeId);
        try (Connection connection = DriverManager.getConnection(
                AbstractNodeIT.DB_URL, AbstractNodeIT.DB_USER, AbstractNodeIT.DB_PASSWORD)) {
            boolean exists;
            try (PreparedStatement query = connection.prepareStatement("SELECT 1 FROM pg_database WHERE datname = ?")) {
                query.setString(1, name);
                try (ResultSet rows = query.executeQuery()) {
                    exists = rows.next();
                }
            }
            if (!exists) {
                try (Statement create = connection.createStatement()) {
                    create.execute("CREATE DATABASE " + name);
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("cannot prepare database " + name + " on the TEST instance", e);
        }
        Flyway.configure()
                .dataSource(AbstractNodeIT.databaseUrl(name), AbstractNodeIT.DB_USER, AbstractNodeIT.DB_PASSWORD)
                .cleanDisabled(false)
                .load()
                .clean();
    }

    private static void shutdown(ManagedChannel channel) {
        channel.shutdownNow();
        try {
            channel.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
