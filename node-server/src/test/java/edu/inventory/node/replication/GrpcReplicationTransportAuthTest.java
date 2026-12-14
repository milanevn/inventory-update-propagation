package edu.inventory.node.replication;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.FetchReply;
import edu.inventory.contracts.v1.FetchRequest;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.node.config.ClusterAuthProperties;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.StockIn;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** {@link GrpcReplicationTransport} sends {@code authorization: Bearer <CLUSTER_TOKEN>} on every call to a peer (T20). */
class GrpcReplicationTransportAuthTest {
    private static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    /** "method -> authorization" of every call the fake peer receives ("-" when absent). */
    private final List<String> received = new CopyOnWriteArrayList<>();
    private Server peer;
    private GrpcReplicationTransport transport;

    @BeforeEach void startPeer() throws IOException {
        int port = freePort();
        peer = NettyServerBuilder.forPort(port)
                .addService(new FakeReplicationService())
                .addService(new FakeNodeService())
                .intercept(new RecordAuthorization())
                .build().start();
        transport = new GrpcReplicationTransport(new NodeProperties("S3", "REPLICA", 9103),
                new ClusterProperties(Map.of("s1", "localhost:" + port)), new EventCodec(),
                new ClusterAuthProperties("peer-token"));
    }

    @AfterEach void stopPeer() throws Exception {
        transport.destroy();
        peer.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
    }

    @Test void everyCallToAPeerCarriesTheClusterToken() {
        transport.applyEvents("S1", 1, List.of(new EventCodec().envelope(UUID.randomUUID(), 1, 1,
                UUID.randomUUID(), new StockIn("P-01", 10, "IN-1-1"))));
        transport.fetchEvents("S1", "S3", 1, 0, 10);
        transport.getStatus("S1");

        assertEquals(List.of("ApplyEvents -> Bearer peer-token", "FetchEvents -> Bearer peer-token",
                "GetStatus -> Bearer peer-token"), received);
    }

    private final class RecordAuthorization implements ServerInterceptor {
        @Override
        public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                                                           ServerCallHandler<Q, R> next) {
            String value = headers.get(AUTHORIZATION);
            received.add(call.getMethodDescriptor().getBareMethodName() + " -> " + (value == null ? "-" : value));
            return next.startCall(call, headers);
        }
    }

    private static final class FakeReplicationService extends ReplicationServiceGrpc.ReplicationServiceImplBase {
        @Override public void applyEvents(EventBatch request, StreamObserver<ApplyReply> observer) {
            observer.onNext(ApplyReply.newBuilder().setResult(ApplyCode.APPLIED).setEpoch(1).setLastAppliedSeq(1).build());
            observer.onCompleted();
        }

        @Override public void fetchEvents(FetchRequest request, StreamObserver<FetchReply> observer) {
            observer.onNext(FetchReply.getDefaultInstance());
            observer.onCompleted();
        }
    }

    private static final class FakeNodeService extends NodeServiceGrpc.NodeServiceImplBase {
        @Override public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> observer) {
            observer.onNext(NodeStatusReply.newBuilder().setNodeId("S1").setRole("PRIMARY").setEpoch(1)
                    .setStatus("READY").build());
            observer.onCompleted();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
