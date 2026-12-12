package edu.inventory.node.support;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;

/** Channels of the tests to a local node, with the default {@code CLUSTER_TOKEN} of application.yml. */
public final class TestChannels {
    /** Default of {@code cluster.auth.token} in application.yml (local only). */
    public static final String CLUSTER_TOKEN = "local_only_change_me";

    private TestChannels() {
    }

    /** Plaintext channel to {@code localhost:port} that sends {@code authorization: Bearer <CLUSTER_TOKEN>}. */
    public static ManagedChannel local(int port) {
        return withToken(port, CLUSTER_TOKEN);
    }

    /** Plaintext channel to {@code localhost:port} that sends the given token. */
    public static ManagedChannel withToken(int port, String token) {
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        return ManagedChannelBuilder.forAddress("localhost", port).usePlaintext()
                .intercept(MetadataUtils.newAttachHeadersInterceptor(headers)).build();
    }

    /** Plaintext channel to {@code localhost:port} without any token. */
    public static ManagedChannel withoutToken(int port) {
        return ManagedChannelBuilder.forAddress("localhost", port).usePlaintext().build();
    }
}
