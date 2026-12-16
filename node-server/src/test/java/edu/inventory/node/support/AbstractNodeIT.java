package edu.inventory.node.support;

import edu.inventory.node.InventoryNodeApplication;
import edu.inventory.node.config.NodeProperties;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.flyway.FlywayMigrationStrategy;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.net.ServerSocket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Base class for integration tests (class name must end with {@code IT}; run by maven-failsafe in
 * {@code mvnw verify}). Boots the real node application as S1/PRIMARY against the dedicated TEST
 * PostgreSQL instance (never the S1..S4 dev databases), isolated from a dev cluster running on the
 * same machine.
 *
 * <ul>
 *   <li>Local: {@code .\scripts\local-pg.ps1 init} creates the TEST instance on localhost:5549.
 *       If it is not running, ITs are SKIPPED with a message (they do not fail the build).</li>
 *   <li>CI ({@code CI=true}): a missing database FAILS the build.</li>
 *   <li>The schema is wiped (Flyway clean) and migrated once per Spring test context. Tests that
 *       need an empty table must delete their own rows; do not rely on execution order.</li>
 *   <li>gRPC port: each Spring test context gets its own free port ({@link #freePort()}), so IT classes with different
 *       configuration (hence different cached contexts alive at the same time) never compete for
 *       one port. Call the node on {@link #grpcPort()}; never hardcode 9101..9104.</li>
 *   <li>Connections: those cached contexts each keep a connection pool open, so the pool is capped
 *       at 4 per context ({@code IT_POOL_SIZE}); every IT class with its own {@code @TestBean} adds one.</li>
 *   <li>Peers: {@code cluster.peers.s1..s4} point to {@link #UNREACHABLE_PEER}, where nobody listens,
 *       so a node under test never sends events to the dev cluster on localhost:9101..9104.</li>
 *   <li>Time: the node reads time only from the {@code java.time.Clock} bean. Tests of time-based
 *       behaviour (S3 delay, periodic checks) replace it with {@link MutableClock} via
 *       {@code @TestBean} and move time forward instead of calling {@code sleep}; see
 *       {@code NodeIsolationIT}.</li>
 *   <li>Replication worker: {@code replication.worker.auto-startup=false}, so the worker of a cached
 *       context never runs while another IT class uses the same database. A test that needs it calls
 *       {@code ReplicationWorker.start()} and {@code stop()} itself; see {@code ReplicationTransportIT}.</li>
 * </ul>
 * Override the database with TEST_DB_HOST, TEST_DB_PORT, TEST_DB_NAME, TEST_DB_USER, TEST_DB_PASSWORD.
 */
@SpringBootTest(classes = InventoryNodeApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Import(AbstractNodeIT.CleanMigrateConfig.class)
public abstract class AbstractNodeIT {

    protected static final String DB_URL = databaseUrl(env("TEST_DB_NAME", "inventory"));
    protected static final String DB_USER = env("TEST_DB_USER", "inventory");
    protected static final String DB_PASSWORD = env("TEST_DB_PASSWORD", "local_only_change_me");

    /**
     * Peer address for every {@code cluster.peers.sN}. Port 1 is outside the ephemeral range, so it can
     * never be the gRPC port of another test context, and nothing listens on it on dev machines or CI.
     */
    protected static final String UNREACHABLE_PEER = "localhost:1";

    /**
     * Connections per Spring test context, and per {@link NodeCluster} node; keeps all cached contexts
     * together well below max_connections.
     */
    static final int IT_POOL_SIZE = 4;

    /** Range of {@link #freePort()}; outside the ephemeral range, see there. */
    static final int PORT_RANGE_START = 20000;
    static final int PORT_RANGE_END = 32767;
    private static final Set<Integer> HANDED_OUT_PORTS = ConcurrentHashMap.newKeySet();

    @Autowired
    private NodeProperties nodeProperties;

    @BeforeAll
    static void requireTestDatabase() {
        try (Connection ignored = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)) {
            // reachable
        } catch (SQLException e) {
            String message = "Test PostgreSQL not reachable at " + DB_URL + " (" + e.getMessage() + "). "
                    + "Start it with: .\\scripts\\local-pg.ps1 start -Node TEST";
            if ("true".equalsIgnoreCase(System.getenv("CI"))) {
                throw new IllegalStateException(message, e);
            }
            LoggerFactory.getLogger(AbstractNodeIT.class).warn("INTEGRATION TESTS SKIPPED - {}", message);
            Assumptions.abort("SKIPPED - " + message);
        }
    }

    /** Invoked once per Spring test context, so every context gets its own gRPC port. */
    @DynamicPropertySource
    static void nodeProperties(DynamicPropertyRegistry registry) {
        int grpcPort = freePort();
        registry.add("spring.datasource.url", () -> DB_URL);
        registry.add("spring.datasource.username", () -> DB_USER);
        registry.add("spring.datasource.password", () -> DB_PASSWORD);
        // Every cached context keeps its own pool open; the default (10) times the number of contexts
        // would exceed PostgreSQL's max_connections (100), and later ITs could not connect at all.
        registry.add("spring.datasource.hikari.maximum-pool-size", () -> IT_POOL_SIZE);
        registry.add("spring.flyway.clean-disabled", () -> "false");
        registry.add("node.id", () -> "S1");
        registry.add("node.role", () -> "PRIMARY");
        registry.add("node.grpc-port", () -> grpcPort);
        registry.add("replication.worker.auto-startup", () -> "false");
        // One node without peers: the startup check would wait for them forever (design section 6).
        registry.add("node.startup-check.enabled", () -> "false");
        for (String peer : new String[] {"s1", "s2", "s3", "s4"}) {
            registry.add("cluster.peers." + peer, () -> UNREACHABLE_PEER);
        }
        // Other ITs (e.g. InventoryQueryIT) insert directly into inventory without stock_in rows;
        // InvariantCheckIT starts and stops InvariantMonitor manually with MutableClock.
        registry.add("recovery.invariant-check.enabled", () -> "false");
        // Single-node ITs without peers disable the background replay worker; replay ITs drive or start it themselves.
        registry.add("recovery.replay.auto-startup", () -> "false");
    }

    /** gRPC port of the node in this test's Spring context. */
    protected int grpcPort() {
        return nodeProperties.grpcPort();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class CleanMigrateConfig {
        @Bean
        FlywayMigrationStrategy cleanThenMigrate() {
            return flyway -> {
                flyway.clean();
                flyway.migrate();
            };
        }
    }

    /** JDBC URL of database {@code name} on the TEST instance; {@link NodeCluster} uses one database per node. */
    static String databaseUrl(String name) {
        return "jdbc:postgresql://" + env("TEST_DB_HOST", "localhost") + ":" + env("TEST_DB_PORT", "5549") + "/" + name;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    /**
     * A free gRPC port for a test node, never handed out twice in this JVM. The node binds it only
     * seconds later (after its Spring context has started), so the port is taken from
     * {@link #PORT_RANGE_START}..{@link #PORT_RANGE_END}, below the ephemeral range of Linux
     * (32768..60999) and Windows (49152..65535): the outgoing connections opened meanwhile (connection
     * pools, gRPC channels between nodes) never get such a port as their local port. A port from
     * {@code new ServerSocket(0)} lies inside that range and could be taken by one of them.
     */
    static int freePort() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int attempt = 0; attempt < 500; attempt++) {
            int port = random.nextInt(PORT_RANGE_START, PORT_RANGE_END + 1);
            if (HANDED_OUT_PORTS.contains(port)) {
                continue;
            }
            try (ServerSocket socket = new ServerSocket(port)) {
                if (HANDED_OUT_PORTS.add(socket.getLocalPort())) {
                    return port;
                }
            } catch (IOException busyOrReserved) {
                // in use, or reserved by the OS (Windows excluded port ranges): try another
            }
        }
        throw new IllegalStateException("no free port in " + PORT_RANGE_START + ".." + PORT_RANGE_END);
    }
}
