package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.ApplyCode;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ReplicationSenderTest {

    private static final Instant NOW = Instant.parse("2026-12-02T10:00:00Z");
    private static final ClusterProperties PEERS = new ClusterProperties(Map.of(
            "s1", "localhost:9101", "s2", "localhost:9102", "s3", "localhost:9103", "s4", "localhost:9104"));
    /** Selects every candidate, as a policy that ignores the per-call limit would. */
    private static final DestinationBatchSelector SELECT_ALL =
            (destination, afterSeq, candidates, now) -> candidates.stream().map(LoggedEvent::envelope).toList();

    @Mock NodeStateRepository nodeState;
    @Mock ReplicationLogRepository logRepository;
    @Mock ReplicationProgressRepository progressRepository;
    @Mock ReplicationTransport transport;

    private ReplicationSender sender;

    @BeforeEach void setUp() {
        sender = senderFor("S1", new ImmediateS2BatchSelector());
    }

    private ReplicationSender senderFor(String nodeId, DestinationBatchSelector selector) {
        return new ReplicationSender(new NodeProperties(nodeId, "PRIMARY", 9101), PEERS, nodeState,
                logRepository, progressRepository, selector, transport, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test void advancesCursorToMinOfReceiverLastAppliedSeqAndMaxSentSeqOnAck() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 3, 3, "READY"));
        when(progressRepository.findLastAckedSeq("S2")).thenReturn(0L, 2L, 3L);
        List<LoggedEvent> batch1 = events(1, 3);
        List<LoggedEvent> batch2 = events(3, 3);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(batch1);
        when(logRepository.findAfterSeq(2L, 500)).thenReturn(batch2);

        // First reply reports partial cumulative ACK (2 < maxSent 3); second over-reports (99 > maxSent 3).
        when(transport.applyEvents(eq("S2"), eq(1L), any()))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 2, "partial"))
                .thenReturn(new DeliveryReceipt(ApplyCode.DUPLICATE, 1, 99, "dup"));

        assertTrue(sender.dispatchDestination("S2"));

        verify(progressRepository).advanceAck("S2", 2L);
        verify(progressRepository).advanceAck("S2", 3L);
    }

    @Test void shipsMoreThan100EventsInContiguousBatchesOf100() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 105, 105, "READY"));
        when(progressRepository.findLastAckedSeq("S2")).thenReturn(0L, 100L, 105L);
        List<LoggedEvent> first100 = events(1, 100);
        List<LoggedEvent> last5 = events(101, 105);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(first100);
        when(logRepository.findAfterSeq(100L, 500)).thenReturn(last5);
        when(transport.applyEvents(eq("S2"), eq(1L), eq(envelopes(first100))))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 100, "ok"));
        when(transport.applyEvents(eq("S2"), eq(1L), eq(envelopes(last5))))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 105, "ok"));

        assertTrue(sender.dispatchDestination("S2"));

        verify(progressRepository).advanceAck("S2", 100L);
        verify(progressRepository).advanceAck("S2", 105L);
        verify(transport, times(2)).applyEvents(eq("S2"), eq(1L), any());
    }

    @Test void leavesCursorUnchangedOnTransportErrorOrNonAckReplies() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 2, 2, "READY"));
        when(progressRepository.findLastAckedSeq("S2")).thenReturn(0L);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 2));

        when(transport.applyEvents(eq("S2"), eq(1L), any()))
                .thenThrow(new ReplicationTransportException("S2", "UNAVAILABLE", "down", null));
        assertFalse(sender.dispatchDestination("S2"));

        for (ApplyCode nonAck : List.of(ApplyCode.GAP_DETECTED, ApplyCode.CONFLICT, ApplyCode.STALE_EPOCH)) {
            lenient().when(transport.applyEvents(eq("S2"), eq(1L), any()))
                    .thenReturn(new DeliveryReceipt(nonAck, 1, 0, nonAck.name()));
            assertFalse(sender.dispatchDestination("S2"));
        }

        verify(progressRepository, never()).advanceAck(any(), anyLong());
    }

    @Test void doesNotShipWhenReplicaOrNotReady() {
        when(nodeState.read()).thenReturn(
                new NodeState("REPLICA", 1, 0, 5, "READY"),
                new NodeState("PRIMARY", 1, 5, 5, "QUARANTINED"),
                new NodeState("PRIMARY", 1, 5, 5, "RESTORING"));

        assertFalse(sender.dispatchDestination("S2"));
        assertFalse(sender.dispatchDestination("S2"));
        assertFalse(sender.dispatchDestination("S2"));

        verifyNoInteractions(logRepository, progressRepository, transport);
    }

    /** The worker, not the policy, holds the 100-event limit of one call on the S2 and S3 routes. */
    @Test void cutsS2AndS3CallsTo100EventsEvenWhenPolicySelectsMore() {
        sender = senderFor("S1", SELECT_ALL);
        for (String destination : List.of("S2", "S3")) {
            when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 150, 150, "READY"));
            when(progressRepository.findLastAckedSeq(destination)).thenReturn(0L, 100L, 150L);
            List<LoggedEvent> all = events(1, 150);
            when(logRepository.findAfterSeq(0L, 500)).thenReturn(all);
            when(logRepository.findAfterSeq(100L, 500)).thenReturn(all.subList(100, 150));
            when(transport.applyEvents(eq(destination), eq(1L), eq(envelopes(all.subList(0, 100)))))
                    .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 100, "ok"));
            when(transport.applyEvents(eq(destination), eq(1L), eq(envelopes(all.subList(100, 150)))))
                    .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 150, "ok"));

            assertTrue(sender.dispatchDestination(destination));

            verify(progressRepository).advanceAck(destination, 100L);
            verify(progressRepository).advanceAck(destination, 150L);
        }
    }

    /** Decision 15: the S4 route ships one whole batch in one call, even above 100 events. */
    @Test void shipsWholeS4BatchInOneCallAbove100Events() {
        sender = senderFor("S2", SELECT_ALL);
        when(nodeState.read()).thenReturn(new NodeState("REPLICA", 1, 0, 130, "READY"));
        when(progressRepository.findLastAckedSeq("S4")).thenReturn(0L, 130L);
        List<LoggedEvent> batch = events(1, 130);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(batch);
        when(transport.applyEvents("S4", 1L, envelopes(batch)))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 130, "ok"));

        assertTrue(sender.dispatchDestination("S4"));

        verify(transport, times(1)).applyEvents(eq("S4"), eq(1L), any());
        verify(progressRepository).advanceAck("S4", 130L);
    }

    @Test void doesNotSendWhenPolicyBatchDoesNotStartRightAfterCursor() {
        sender = senderFor("S1", (destination, afterSeq, candidates, now) ->
                List.of(candidates.get(1).envelope()));
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 2, 2, "READY"));
        when(progressRepository.findLastAckedSeq("S2")).thenReturn(0L);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 2));

        assertFalse(sender.dispatchDestination("S2"));

        verifyNoInteractions(transport);
    }

    /** Epoch-1 routes: S1 -> S2, S1 -> S3, S2 -> S4 (docs/thiet-ke.md, section 4). */
    @Test void activeDestinationsFollowEpochOneRoutes() {
        NodeState readyPrimary = new NodeState("PRIMARY", 1, 5, 5, "READY");
        NodeState readyReplica = new NodeState("REPLICA", 1, 0, 5, "READY");
        NodeState quarantinedReplica = new NodeState("REPLICA", 1, 0, 5, "QUARANTINED");

        assertEquals(List.of("S2", "S3"), senderFor("S1", SELECT_ALL).activeDestinations(readyPrimary));
        assertEquals(List.of(), senderFor("S1", SELECT_ALL).activeDestinations(readyReplica));
        assertEquals(List.of("S4"), senderFor("S2", SELECT_ALL).activeDestinations(readyReplica));
        assertEquals(List.of(), senderFor("S2", SELECT_ALL).activeDestinations(quarantinedReplica));
        assertEquals(List.of(), senderFor("S3", SELECT_ALL).activeDestinations(readyReplica));
        assertEquals(List.of(), senderFor("S4", SELECT_ALL).activeDestinations(readyReplica));
    }

    private static List<LoggedEvent> events(long fromSeq, long toSeq) {
        return LongStream.rangeClosed(fromSeq, toSeq)
                .mapToObj(seq -> new LoggedEvent(
                        new EventEnvelope(UUID.randomUUID(), 1, seq, EventType.STOCK_IN,
                                UUID.randomUUID(), 1, "{\"productCode\":\"P-01\",\"quantity\":1,\"voucherNo\":\"IN-1-" + seq + "\"}"),
                        NOW))
                .toList();
    }

    private static List<EventEnvelope> envelopes(List<LoggedEvent> logged) {
        return logged.stream().map(LoggedEvent::envelope).toList();
    }
}
