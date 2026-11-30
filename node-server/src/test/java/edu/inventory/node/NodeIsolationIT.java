package edu.inventory.node;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.node.support.AbstractNodeIT;
import edu.inventory.node.support.MutableClock;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.test.context.bean.override.convention.TestBean;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks the isolation guarantees of {@link AbstractNodeIT} and shows how to use the simulated clock.
 *
 * <p>The {@code @TestBean} clock makes this class's Spring context differ from the default one used by
 * {@code NodeStatusIT}, so one {@code mvnw verify} keeps two node contexts alive at the same time; both
 * must start, each on its own gRPC port.
 */
class NodeIsolationIT extends AbstractNodeIT {

    private static final List<Integer> DEV_CLUSTER_GRPC_PORTS = List.of(9101, 9102, 9103, 9104);

    /** Replaces the node's {@code Clock} bean for this context; see {@link #simulatedClock()}. */
    @TestBean(methodName = "simulatedClock")
    Clock clock;

    @Autowired Environment environment;
    @Autowired ApplicationContext context;

    static Clock simulatedClock() {
        return new MutableClock();
    }

    @Test void peersPointToAPortWhereNobodyListens() {
        for (String peer : List.of("s1", "s2", "s3", "s4")) {
            assertEquals(UNREACHABLE_PEER, environment.getProperty("cluster.peers." + peer), peer);
        }
        String[] hostPort = UNREACHABLE_PEER.split(":");
        int port = Integer.parseInt(hostPort[1]);
        assertFalse(DEV_CLUSTER_GRPC_PORTS.contains(port));
        assertThrows(IOException.class, () -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(hostPort[0], port), 5_000);
            }
        }, "something listens on " + UNREACHABLE_PEER + "; events from tests could reach it");
    }

    @Test void nodeServesGrpcOnThePortOfItsOwnContext() throws InterruptedException {
        assertFalse(DEV_CLUSTER_GRPC_PORTS.contains(grpcPort()), "test node must not use a dev cluster port");

        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcPort()).usePlaintext().build();
        try {
            NodeStatusReply reply = NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance());
            assertEquals("S1", reply.getNodeId());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    /** Example: move time forward instead of {@code sleep}; every node bean sees the same simulated time. */
    @Test void simulatedClockIsTheNodeClockAndMovesOnlyWhenTheTestSaysSo() {
        MutableClock simulated = (MutableClock) clock;
        assertSame(simulated, context.getBean(Clock.class));

        Instant start = Instant.parse("2026-03-01T08:00:00Z");
        simulated.setInstant(start);
        assertEquals(start, clock.instant(), "time must not move by itself");

        simulated.advance(Duration.ofSeconds(5));
        assertEquals(start.plusSeconds(5), context.getBean(Clock.class).instant());
        assertThrows(IllegalArgumentException.class, () -> simulated.advance(Duration.ofSeconds(-1)));
    }
}
