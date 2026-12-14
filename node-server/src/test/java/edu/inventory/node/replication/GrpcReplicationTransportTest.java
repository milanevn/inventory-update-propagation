package edu.inventory.node.replication;

import edu.inventory.contracts.v1.FetchReply;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.ReplicationEvent;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.config.ClusterAuthProperties;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.ProductCreated;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Unit tests for {@link GrpcReplicationTransport#toFetchBatch(String, long, FetchReply)}. */
class GrpcReplicationTransportTest {

    private final EventCodec codec = new EventCodec();
    private final GrpcReplicationTransport transport = new GrpcReplicationTransport(
            new NodeProperties("S3", "REPLICA", 9103),
            new ClusterProperties(Map.of("s1", "localhost:9101")),
            codec, new ClusterAuthProperties("test-token"));

    @Test void parsesValidContiguousFetchReply() {
        EventEnvelope e1 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        FetchReply reply = FetchReply.newBuilder()
                .addEvents(codec.toReplicationEvent(e1))
                .setHighWatermarkSeq(3)
                .build();

        FetchBatch batch = transport.toFetchBatch("S1", 1, reply);

        assertEquals(1, batch.events().size());
        assertEquals(2L, batch.events().get(0).seq());
        assertEquals(3L, batch.highWatermarkSeq());
    }

    @Test void rejectsInvalidRepliesWithReplicationTransportException() {
        EventEnvelope seq3 = codec.envelope(UUID.randomUUID(), 1, 3, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));

        // high_watermark_seq behind after_seq
        assertEquals("INVALID_REPLY", assertThrows(ReplicationTransportException.class, () ->
                transport.toFetchBatch("S1", 5, FetchReply.newBuilder().setHighWatermarkSeq(4).build())).statusCode());

        // non-contiguous seq (expected 2 after after_seq=1, got 3)
        assertEquals("INVALID_REPLY", assertThrows(ReplicationTransportException.class, () ->
                transport.toFetchBatch("S1", 1, FetchReply.newBuilder()
                        .addEvents(codec.toReplicationEvent(seq3))
                        .setHighWatermarkSeq(3)
                        .build())).statusCode());

        // malformed wire event
        ReplicationEvent malformed = ReplicationEvent.newBuilder()
                .setEventId("not-a-uuid")
                .setEpoch(1)
                .setSeq(2)
                .setOperation(OperationType.CREATE_PRODUCT)
                .setSchemaVersion(1)
                .build();
        assertEquals("INVALID_REPLY", assertThrows(ReplicationTransportException.class, () ->
                transport.toFetchBatch("S1", 1, FetchReply.newBuilder()
                        .addEvents(malformed)
                        .setHighWatermarkSeq(2)
                        .build())).statusCode());
    }
}
