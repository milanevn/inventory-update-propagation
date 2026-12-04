package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GrpcPeerStatusClientTest {

    @Test void fetchesReachablePeerStatusAndReturnsEmptyForUnreachableOrMissingPeer() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        Server server = NettyServerBuilder.forPort(port).addService(new NodeServiceGrpc.NodeServiceImplBase() {
            @Override public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> observer) {
                observer.onNext(NodeStatusReply.newBuilder()
                        .setNodeId("S2")
                        .setRole("REPLICA")
                        .setEpoch(2)
                        .setLastIssuedSeq(0)
                        .setLastAppliedSeq(7)
                        .setStatus("READY")
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        try {
            GrpcPeerStatusClient client = new GrpcPeerStatusClient(new ClusterProperties(Map.of(
                    "s2", "localhost:" + port,
                    "s3", "localhost:1")));

            assertEquals(Optional.of(new PeerStatus("S2", "REPLICA", 2, 0, 7, "READY")), client.fetchStatus("S2"));
            assertTrue(client.fetchStatus("S3").isEmpty());
            assertTrue(client.fetchStatus("S4").isEmpty());
        } finally {
            server.shutdownNow();
        }
    }

    @Test void ignoresMalformedGetStatusReply() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        Server server = NettyServerBuilder.forPort(port).addService(new NodeServiceGrpc.NodeServiceImplBase() {
            @Override public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> observer) {
                observer.onNext(NodeStatusReply.newBuilder().setNodeId("S2").setEpoch(0).build());
                observer.onCompleted();
            }
        }).build().start();
        try {
            GrpcPeerStatusClient client = new GrpcPeerStatusClient(new ClusterProperties(Map.of(
                    "s2", "localhost:" + port)));
            assertTrue(client.fetchStatus("S2").isEmpty());
        } finally {
            server.shutdownNow();
        }
    }
}
