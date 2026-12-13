package edu.inventory.node.grpc;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.ReplicationServiceGrpc;
import edu.inventory.node.config.ClusterAuthProperties;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Set;

/**
 * Checks {@code authorization: Bearer <CLUSTER_TOKEN>} on the internal RPCs (docs/thiet-ke.md, section 5):
 * every {@code ReplicationService} RPC, {@code NodeService/UpdatePolicy} and {@code NodeService/Promote}.
 * {@code InventoryService} and {@code GetStatus} need no token. A missing or wrong token closes the call with
 * {@code UNAUTHENTICATED} before the service runs, so nothing is read or written.
 */
@Component
public class ClusterTokenInterceptor implements ServerInterceptor {
    private static final Logger log = LoggerFactory.getLogger(ClusterTokenInterceptor.class);

    static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final String BEARER = "Bearer ";
    private static final Set<String> PROTECTED_METHODS = Set.of(
            NodeServiceGrpc.getUpdatePolicyMethod().getFullMethodName(),
            NodeServiceGrpc.getPromoteMethod().getFullMethodName());

    private final byte[] expected;

    public ClusterTokenInterceptor(ClusterAuthProperties properties) {
        this.expected = properties.token().getBytes(StandardCharsets.UTF_8);
        if (properties.isLocalDefault()) {
            log.warn("CLUSTER_TOKEN is the local default '{}': set the same CLUSTER_TOKEN on every node "
                    + "and the CLI outside the local cluster", ClusterAuthProperties.LOCAL_DEFAULT_TOKEN);
        }
    }

    static boolean requiresToken(String fullMethodName) {
        return ReplicationServiceGrpc.SERVICE_NAME.equals(
                MethodDescriptor.extractFullServiceName(fullMethodName))
                || PROTECTED_METHODS.contains(fullMethodName);
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                                                       ServerCallHandler<Q, R> next) {
        String method = call.getMethodDescriptor().getFullMethodName();
        if (!requiresToken(method)) {
            return next.startCall(call, headers);
        }
        String header = headers.get(AUTHORIZATION);
        if (header == null || !header.startsWith(BEARER)) {
            return refuse(call, method, "missing token");
        }
        byte[] given = header.substring(BEARER.length()).getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(expected, given)) {
            return refuse(call, method, "wrong token");
        }
        return next.startCall(call, headers);
    }

    private static <Q, R> ServerCall.Listener<Q> refuse(ServerCall<Q, R> call, String method, String reason) {
        log.warn("UNAUTHENTICATED method={} reason={}", method, reason);
        call.close(Status.UNAUTHENTICATED.withDescription(reason + " (authorization: Bearer <CLUSTER_TOKEN>)"),
                new Metadata());
        return new ServerCall.Listener<>() { };
    }
}
