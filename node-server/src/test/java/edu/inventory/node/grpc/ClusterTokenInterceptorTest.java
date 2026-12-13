package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.ApplyCode;
import edu.inventory.contracts.v1.ApplyReply;
import edu.inventory.contracts.v1.EventBatch;
import edu.inventory.contracts.v1.FetchReply;
import edu.inventory.contracts.v1.FetchRequest;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.node.config.ClusterAuthProperties;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link ClusterTokenInterceptor}: which RPCs need {@code CLUSTER_TOKEN} and what a missing or wrong one gets (T20). */
class ClusterTokenInterceptorTest {
    private static final String TOKEN = "secret-token";

    private final AtomicInteger protectedCalls = new AtomicInteger();
    private Server server;
    private int port;

    @BeforeEach void startServer() throws IOException {
        port = freePort();
        ClusterTokenInterceptor interceptor = new ClusterTokenInterceptor(new ClusterAuthProperties(TOKEN));
        server = NettyServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(new FakeNodeService(), interceptor))
                .addService(ServerInterceptors.intercept(new FakeReplicationService(), interceptor))
                .addService(ServerInterceptors.intercept(new FakeInventoryService(), interceptor))
                .build().start();
    }

    @AfterEach void stopServer() throws InterruptedException {
        server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
    }

    @Test void protectedRpcsWithoutTokenAreUnauthenticatedAndNeverReachTheService() throws Exception {
        assertEveryProtectedRpcRefused(null);
    }

    @Test void protectedRpcsWithWrongTokenAreUnauthenticated() throws Exception {
        assertEveryProtectedRpcRefused("Bearer wrong-token");
    }

    @Test void tokenWithoutBearerSchemeIsUnauthenticated() throws Exception {
        assertEveryProtectedRpcRefused(TOKEN);
        assertEveryProtectedRpcRefused("Basic " + TOKEN);
    }

    @Test void protectedRpcsWithTheRightTokenReachTheService() throws Throwable {
        ManagedChannel channel = channel("Bearer " + TOKEN);
        try {
            for (Executable call : protectedCalls(channel)) {
                call.execute();
            }
            assertEquals(4, protectedCalls.get());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test void getStatusAndInventoryServiceNeedNoToken() throws Exception {
        ManagedChannel channel = channel(null);
        try {
            assertEquals("fake", NodeServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance()).getNodeId());
            assertEquals("fake", InventoryServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getInventory(InventoryQuery.getDefaultInstance()).getNodeId());
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    /**
     * Every RPC of the three services, with whether it needs the token (docs/thiet-ke.md, section 5). An RPC
     * added to the {@code .proto} fails this test until it is classified here, so it never ends up open by default.
     */
    private static final Map<String, Boolean> NEEDS_TOKEN = Map.of(
            ReplicationServiceGrpc.getApplyEventsMethod().getFullMethodName(), true,
            ReplicationServiceGrpc.getFetchEventsMethod().getFullMethodName(), true,
            NodeServiceGrpc.getUpdatePolicyMethod().getFullMethodName(), true,
            NodeServiceGrpc.getPromoteMethod().getFullMethodName(), true,
            NodeServiceGrpc.getGetStatusMethod().getFullMethodName(), false,
            InventoryServiceGrpc.getExecuteCommandMethod().getFullMethodName(), false,
            InventoryServiceGrpc.getGetInventoryMethod().getFullMethodName(), false,
            InventoryServiceGrpc.getListInventoryMethod().getFullMethodName(), false);

    @Test void everyRpcIsClassifiedAndOnlyReplicationUpdatePolicyAndPromoteRequireToken() {
        Set<String> all = Stream.of(ReplicationServiceGrpc.getServiceDescriptor(),
                        NodeServiceGrpc.getServiceDescriptor(), InventoryServiceGrpc.getServiceDescriptor())
                .flatMap(service -> service.getMethods().stream())
                .map(MethodDescriptor::getFullMethodName)
                .collect(Collectors.toSet());
        assertEquals(all, NEEDS_TOKEN.keySet(), "classify every RPC of the .proto in NEEDS_TOKEN");
        NEEDS_TOKEN.forEach((method, needsToken) ->
                assertEquals(needsToken, ClusterTokenInterceptor.requiresToken(method), method));
    }

    @Test void blankOrNonAsciiTokenIsRejectedAtStartup() {
        assertThrows(IllegalArgumentException.class, () -> new ClusterAuthProperties(null));
        assertThrows(IllegalArgumentException.class, () -> new ClusterAuthProperties(" "));
        assertThrows(IllegalArgumentException.class, () -> new ClusterAuthProperties("mật-khẩu"));
        assertThrows(IllegalArgumentException.class, () -> new ClusterAuthProperties("tab\there"));
    }

    @Test void localDefaultTokenIsRecognised() {
        assertTrue(new ClusterAuthProperties(ClusterAuthProperties.LOCAL_DEFAULT_TOKEN).isLocalDefault());
        assertFalse(new ClusterAuthProperties(TOKEN).isLocalDefault());
    }

    private void assertEveryProtectedRpcRefused(String authorization) throws InterruptedException {
        ManagedChannel channel = channel(authorization);
        try {
            for (Executable call : protectedCalls(channel)) {
                StatusRuntimeException e = assertThrows(StatusRuntimeException.class, call);
                assertEquals(Status.Code.UNAUTHENTICATED, e.getStatus().getCode());
            }
            assertEquals(0, protectedCalls.get(), "a refused call must not reach the service");
        } finally {
            channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    private static Executable[] protectedCalls(ManagedChannel channel) {
        ReplicationServiceGrpc.ReplicationServiceBlockingStub replication =
                ReplicationServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS);
        NodeServiceGrpc.NodeServiceBlockingStub node =
                NodeServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS);
        return new Executable[] {
                () -> replication.applyEvents(EventBatch.getDefaultInstance()),
                () -> replication.fetchEvents(FetchRequest.getDefaultInstance()),
                () -> node.updatePolicy(PolicyUpdateRequest.getDefaultInstance()),
                () -> node.promote(PromoteRequest.getDefaultInstance()),
        };
    }

    private ManagedChannel channel(String authorization) {
        ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forAddress("localhost", port).usePlaintext();
        if (authorization != null) {
            Metadata headers = new Metadata();
            headers.put(ClusterTokenInterceptor.AUTHORIZATION, authorization);
            builder.intercept(MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        return builder.build();
    }

    private final class FakeNodeService extends NodeServiceGrpc.NodeServiceImplBase {
        @Override public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> observer) {
            observer.onNext(NodeStatusReply.newBuilder().setNodeId("fake").build());
            observer.onCompleted();
        }

        @Override public void updatePolicy(PolicyUpdateRequest request, StreamObserver<PolicyUpdateReply> observer) {
            protectedCalls.incrementAndGet();
            observer.onNext(PolicyUpdateReply.getDefaultInstance());
            observer.onCompleted();
        }

        @Override public void promote(PromoteRequest request, StreamObserver<PromoteReply> observer) {
            protectedCalls.incrementAndGet();
            observer.onNext(PromoteReply.getDefaultInstance());
            observer.onCompleted();
        }
    }

    private final class FakeReplicationService extends ReplicationServiceGrpc.ReplicationServiceImplBase {
        @Override public void applyEvents(EventBatch request, StreamObserver<ApplyReply> observer) {
            protectedCalls.incrementAndGet();
            observer.onNext(ApplyReply.newBuilder().setResult(ApplyCode.APPLIED).build());
            observer.onCompleted();
        }

        @Override public void fetchEvents(FetchRequest request, StreamObserver<FetchReply> observer) {
            protectedCalls.incrementAndGet();
            observer.onNext(FetchReply.getDefaultInstance());
            observer.onCompleted();
        }
    }

    private static final class FakeInventoryService extends InventoryServiceGrpc.InventoryServiceImplBase {
        @Override public void getInventory(InventoryQuery request, StreamObserver<InventoryReply> observer) {
            observer.onNext(InventoryReply.newBuilder().setNodeId("fake").build());
            observer.onCompleted();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
