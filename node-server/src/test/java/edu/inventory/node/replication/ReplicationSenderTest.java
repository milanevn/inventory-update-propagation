package edu.inventory.node.replication;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.domain.ReplicationTransport;
import edu.inventory.domain.ReplicationTransport.ApplyCode;
import edu.inventory.domain.ReplicationTransport.DeliveryReceipt;
import edu.inventory.node.config.ClusterProperties;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.policy.CommittedEvent;
import edu.inventory.node.policy.ImmediateReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicy;
import edu.inventory.node.policy.ReplicationPolicyRegistry;
import edu.inventory.node.support.MutableClock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ReplicationSenderTest {

    private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");
    private static final ClusterProperties PEERS = new ClusterProperties(Map.of(
            "s1", "localhost:9101", "s2", "localhost:9102", "s3", "localhost:9103", "s4", "localhost:9104"));

    @Mock NodeStateRepository nodeState;
    @Mock ReplicationLogRepository logRepository;
    @Mock ReplicationProgressRepository progressRepository;
    @Mock ReplicationTransport transport;
    @Mock PeerStatusProbe statusProbe;
    @Mock ApplicationEventPublisher publisher;

    private MutableClock clock;
    private ReplicationSender sender;

    @BeforeEach void setUp() {
        clock = new MutableClock(NOW, ZoneOffset.UTC);
        sender = senderFor("S1", new ImmediateReplicationPolicy());
    }

    private ReplicationSender senderFor(String nodeId, ReplicationPolicy... policies) {
        return senderFor(nodeId, new StartupGate(new StartupCheckProperties(false)), policies);
    }

    private ReplicationSender senderFor(String nodeId, StartupGate gate, ReplicationPolicy... policies) {
        return new ReplicationSender(new NodeProperties(nodeId, "PRIMARY", 9101), PEERS, nodeState,
                logRepository, progressRepository, new ReplicationPolicyRegistry(List.of(policies)), transport,
                statusProbe, new RetryBackoff(() -> 0.5), clock, publisher, gate);
    }

    private static ReplicationPolicy selectAll(String... destinations) {
        return policy((afterSeq, candidates) -> candidates, destinations);
    }

    private static ReplicationPolicy policy(
            BiFunction<Long, List<CommittedEvent>, List<CommittedEvent>> select,
            String... destinations) {
        return new ReplicationPolicy() {
            @Override
            public Set<String> destinationNodeIds() {
                return Set.of(destinations);
            }

            @Override
            public List<CommittedEvent> selectBatch(long afterSeq, List<CommittedEvent> candidates, Instant now) {
                return select.apply(afterSeq, candidates);
            }
        };
    }

    private static ReplicationProgress progressAt(String peer, long cursor) {
        return new ReplicationProgress(peer, cursor, 0, null, null);
    }

    @Test void advancesCursorToMinOfReceiverLastAppliedSeqAndMaxSentSeqOnAck() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 3, 3, "READY"));
        when(progressRepository.find("S2")).thenReturn(
                progressAt("S2", 0), progressAt("S2", 2), progressAt("S2", 3));
        List<CommittedEvent> batch1 = events(1, 3);
        List<CommittedEvent> batch2 = events(3, 3);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(batch1);
        when(logRepository.findAfterSeq(2L, 500)).thenReturn(batch2);

        when(transport.applyEvents(eq("S2"), eq(1L), any()))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 2, "partial"))
                .thenReturn(new DeliveryReceipt(ApplyCode.DUPLICATE, 1, 99, "dup"));

        assertTrue(sender.dispatchDestination("S2"));

        verify(progressRepository).advanceAck("S2", 2L);
        verify(progressRepository).advanceAck("S2", 3L);
    }

    @Test void shipsMoreThan100EventsInContiguousBatchesOf100() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 105, 105, "READY"));
        when(progressRepository.find("S2")).thenReturn(
                progressAt("S2", 0), progressAt("S2", 100), progressAt("S2", 105));
        List<CommittedEvent> first100 = events(1, 100);
        List<CommittedEvent> last5 = events(101, 105);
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

    /** T08: transport failure records durable backoff and skips sends until next_retry_at is reached. */
    @Test void recordsPersistentBackoffOnTransportFailureAndHonoursNextRetryAt() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 2, 2, "READY"));
        Instant firstRetryAt = NOW.plusMillis(500);
        ReplicationProgress afterFirstFailure = new ReplicationProgress("S2", 0, 1, firstRetryAt, "UNAVAILABLE: down");

        when(progressRepository.find("S2")).thenReturn(
                progressAt("S2", 0),
                afterFirstFailure,
                afterFirstFailure,
                progressAt("S2", 2));
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 2));
        when(transport.applyEvents(eq("S2"), eq(1L), any()))
                .thenThrow(new ReplicationTransportException("S2", "UNAVAILABLE", "down", null))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 2, "ok"));

        // 1st attempt fails -> records retry_count=1 and next_retry_at = NOW + 500ms
        assertFalse(sender.dispatchDestination("S2"));
        verify(progressRepository).recordFailure(eq("S2"), eq(1), eq(firstRetryAt), anyString());
        verify(progressRepository, never()).advanceAck(any(), anyLong());

        // Before next_retry_at -> skipped without calling transport
        clock.advance(Duration.ofMillis(499));
        assertFalse(sender.dispatchDestination("S2"));
        verify(transport, times(1)).applyEvents(eq("S2"), eq(1L), any());

        // At next_retry_at -> retries and advances cursor
        clock.advance(Duration.ofMillis(1));
        assertTrue(sender.dispatchDestination("S2"));
        verify(transport, times(2)).applyEvents(eq("S2"), eq(1L), any());
        verify(progressRepository).advanceAck("S2", 2L);
    }

    /** T07 / T27: GAP_DETECTED rewinds cursor to receiver's last_applied_seq and resends immediately. */
    @Test void gapDetectedRewindsCursorAndResendsFromNextSeq() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 6, 6, "READY"));
        when(progressRepository.find("S2")).thenReturn(
                progressAt("S2", 5),
                progressAt("S2", 3),
                progressAt("S2", 6));
        List<CommittedEvent> only6 = events(6, 6);
        List<CommittedEvent> from4To6 = events(4, 6);
        when(logRepository.findAfterSeq(5L, 500)).thenReturn(only6);
        when(logRepository.findAfterSeq(3L, 500)).thenReturn(from4To6);
        when(transport.applyEvents("S2", 1L, envelopes(only6)))
                .thenReturn(new DeliveryReceipt(ApplyCode.GAP_DETECTED, 1, 3, "gap"));
        when(transport.applyEvents("S2", 1L, envelopes(from4To6)))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 6, "ok"));

        assertTrue(sender.dispatchDestination("S2"));

        verify(progressRepository).setCursor("S2", 3L);
        verify(progressRepository).advanceAck("S2", 6L);
    }

    /** T27: when idle with cursor > 0, periodic GetStatus detects rolled-back replica and catches it up. */
    @Test void idleStatusProbeDetectsRolledBackReplicaAndCatchesUp() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 10, 10, "READY"));
        when(progressRepository.find("S2")).thenReturn(
                progressAt("S2", 10),
                progressAt("S2", 10),
                progressAt("S2", 10));
        when(statusProbe.getStatus("S2")).thenReturn(new PeerNodeStatus("S2", "REPLICA", 1, 0, 5, "READY"));
        when(progressRepository.setCursor("S2", 5L)).thenReturn(progressAt("S2", 5));
        List<CommittedEvent> from6To10 = events(6, 10);
        when(logRepository.findAfterSeq(5L, 500)).thenReturn(from6To10);
        when(transport.applyEvents("S2", 1L, envelopes(from6To10)))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 10, "ok"));

        // First idle call establishes the probe baseline without calling GetStatus immediately.
        assertFalse(sender.dispatchDestination("S2"));
        verifyNoInteractions(statusProbe, transport);

        // After STATUS_PROBE_INTERVAL, probe detects seq 5 < cursor 10 and resends 6..10.
        clock.advance(ReplicationSender.STATUS_PROBE_INTERVAL);
        assertTrue(sender.dispatchDestination("S2"));

        verify(progressRepository).setCursor("S2", 5L);
        verify(progressRepository).advanceAck("S2", 10L);
    }

    @Test void conflictPausesDestinationUntilPeerRecoversToReady() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 5, 5, "READY"));
        when(progressRepository.find("S2")).thenReturn(
                progressAt("S2", 3),
                progressAt("S2", 3),
                progressAt("S2", 3),
                progressAt("S2", 3),
                progressAt("S2", 5));
        List<CommittedEvent> from4To5 = events(4, 5);
        when(logRepository.findAfterSeq(3L, 500)).thenReturn(from4To5);
        when(transport.applyEvents("S2", 1L, envelopes(from4To5)))
                .thenReturn(new DeliveryReceipt(ApplyCode.CONFLICT, 1, 3, "diverged"))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 5, "ok"));

        // 1. CONFLICT pauses sends and records the error without moving cursor
        assertFalse(sender.dispatchDestination("S2"));
        verify(progressRepository).recordConflict(eq("S2"), anyString());
        verify(progressRepository, never()).advanceAck(any(), anyLong());

        // 2. Immediate dispatch does nothing while paused
        assertFalse(sender.dispatchDestination("S2"));
        verify(transport, times(1)).applyEvents(eq("S2"), eq(1L), any());

        // 3. After probe interval, peer is still QUARANTINED -> stays paused
        clock.advance(ReplicationSender.STATUS_PROBE_INTERVAL);
        when(statusProbe.getStatus("S2"))
                .thenReturn(new PeerNodeStatus("S2", "REPLICA", 1, 0, 3, "QUARANTINED"))
                .thenReturn(new PeerNodeStatus("S2", "REPLICA", 1, 0, 3, "READY"));
        assertFalse(sender.dispatchDestination("S2"));
        verify(transport, times(1)).applyEvents(eq("S2"), eq(1L), any());

        // 4. After another probe interval, peer recovered to READY -> resumes and delivers 4..5
        clock.advance(ReplicationSender.STATUS_PROBE_INTERVAL);
        when(progressRepository.setCursor("S2", 3L)).thenReturn(progressAt("S2", 3));
        assertTrue(sender.dispatchDestination("S2"));
        verify(transport, times(2)).applyEvents(eq("S2"), eq(1L), any());
        verify(progressRepository).advanceAck("S2", 5L);
    }

    @Test void staleEpochPublishesStaleEpochDetectedAndDoesNotAdvanceCursor() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 2, 2, "READY"));
        when(progressRepository.find("S2")).thenReturn(progressAt("S2", 0));
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 2));
        when(transport.applyEvents(eq("S2"), eq(1L), any()))
                .thenReturn(new DeliveryReceipt(ApplyCode.STALE_EPOCH, 2, 2, "stale"));

        assertFalse(sender.dispatchDestination("S2"));

        verify(publisher).publishEvent(new StaleEpochDetected(2L, "S2", "ApplyEvents"));
        verify(progressRepository, never()).advanceAck(any(), anyLong());
        // Backs off like a failed send, so an old primary does not resend every 500 ms until it steps down
        verify(progressRepository).recordFailure(eq("S2"), eq(1), eq(NOW.plusMillis(500)), startsWith("STALE_EPOCH"));
    }

    /**
     * After a restart in epoch >= 2 the in-memory handover mark is gone; a cursor already past the
     * epoch's start_seq means the handover was done, so the sender neither asks GetStatus nor rewinds.
     * The epoch_history route is read once and cached.
     */
    @Test void restartInSameEpochKeepsCursorPastStartSeqAndCachesRoute() {
        sender = senderFor("S2", selectAll("S3"));
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 2, 9, 9, "READY"));
        when(logRepository.findEpochRoute(2L)).thenReturn(Optional.of(new EpochRoute(2, 6, "S2")));
        when(progressRepository.find("S3")).thenReturn(progressAt("S3", 7), progressAt("S3", 9));
        List<CommittedEvent> from8To9 = events(8, 9);
        when(logRepository.findAfterSeq(7L, 500)).thenReturn(from8To9);
        when(transport.applyEvents("S3", 2L, envelopes(from8To9)))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 2, 9, "ok"));

        assertTrue(sender.dispatchDestination("S3"));
        assertFalse(sender.dispatchDestination("S3"));

        verify(progressRepository).advanceAck("S3", 9L);
        verify(progressRepository, never()).setCursor(any(), anyLong());
        verifyNoInteractions(statusProbe);
        verify(logRepository, times(1)).findEpochRoute(2L);
    }

    /** T13 / T15: becoming a source in epoch >= 2 queries GetStatus and sets cursor to min(last_applied_seq, start_seq - 1). */
    @Test void newEpochHandoverSetsCursorToMinOfPeerAppliedAndStartSeqMinusOne() {
        sender = senderFor("S2", selectAll("S3"));
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 2, 7, 7, "READY"));
        when(logRepository.findEpochRoute(2L)).thenReturn(Optional.of(new EpochRoute(2, 6, "S2")));
        when(progressRepository.find("S3")).thenReturn(progressAt("S3", 0), progressAt("S3", 7));
        // S3 had a lost write from old primary at seq 6..8 (last_applied_seq = 8 > start_seq - 1 = 5)
        when(statusProbe.getStatus("S3")).thenReturn(new PeerNodeStatus("S3", "REPLICA", 1, 0, 8, "READY"));
        when(progressRepository.setCursor("S3", 5L)).thenReturn(progressAt("S3", 5));
        List<CommittedEvent> from6To7 = events(6, 7);
        when(logRepository.findAfterSeq(5L, 500)).thenReturn(from6To7);
        when(transport.applyEvents("S3", 2L, envelopes(from6To7)))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 2, 7, "ok"));

        assertTrue(sender.dispatchDestination("S3"));

        verify(progressRepository).setCursor("S3", 5L);
        verify(progressRepository).advanceAck("S3", 7L);
    }

    @Test void newEpochHandoverRecordsBackoffWhenPeerGetStatusFailsAndPublishesStaleOnHigherEpoch() {
        sender = senderFor("S2", selectAll("S1", "S3"));
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 2, 6, 6, "READY"));
        when(logRepository.findEpochRoute(2L)).thenReturn(Optional.of(new EpochRoute(2, 6, "S2")));
        when(progressRepository.find("S1")).thenReturn(progressAt("S1", 0));
        when(progressRepository.find("S3")).thenReturn(progressAt("S3", 0));

        when(statusProbe.getStatus("S1"))
                .thenThrow(new ReplicationTransportException("S1", "UNAVAILABLE", "down", null));
        when(statusProbe.getStatus("S3"))
                .thenReturn(new PeerNodeStatus("S3", "PRIMARY", 3, 6, 6, "READY"));

        assertFalse(sender.dispatchDestination("S1"));
        verify(progressRepository).recordFailure(eq("S1"), eq(1), eq(NOW.plusMillis(500)), anyString());

        assertFalse(sender.dispatchDestination("S3"));
        verify(publisher).publishEvent(new StaleEpochDetected(3L, "S3", "GetStatus"));
        // Backs off too, so the stale source does not ask GetStatus and publish again every 500 ms
        verify(progressRepository).recordFailure(eq("S3"), eq(1), eq(NOW.plusMillis(500)), startsWith("STALE_EPOCH"));
        verifyNoInteractions(transport);
    }

    /** Docs/thiet-ke.md section 4 route table across all five cluster situations. */
    @Test void activeDestinationsMatchDesignRouteTableAcrossEpochs() {
        NodeState readyPrimaryE1 = new NodeState("PRIMARY", 1, 5, 5, "READY");
        NodeState readyReplicaE1 = new NodeState("REPLICA", 1, 0, 5, "READY");
        NodeState quarantined = new NodeState("REPLICA", 1, 0, 5, "QUARANTINED");

        // 1. Normal epoch 1 (S1 primary, S4 source S2)
        assertEquals(List.of("S2", "S3"), senderFor("S1").activeDestinations(readyPrimaryE1));
        assertEquals(List.of(), senderFor("S1").activeDestinations(readyReplicaE1));
        assertEquals(List.of("S4"), senderFor("S2").activeDestinations(readyReplicaE1));
        assertEquals(List.of(), senderFor("S2").activeDestinations(quarantined));
        assertEquals(List.of(), senderFor("S3").activeDestinations(readyReplicaE1));
        assertEquals(List.of(), senderFor("S4").activeDestinations(readyReplicaE1));

        // 2. S2 promoted (s4Source = S2): S2 -> S1, S3, S4
        when(logRepository.findEpochRoute(2L)).thenReturn(Optional.of(new EpochRoute(2, 6, "S2")));
        assertEquals(List.of("S1", "S3", "S4"),
                senderFor("S2").activeDestinations(new NodeState("PRIMARY", 2, 6, 6, "READY")));

        // 3. S3 promoted while S2 is alive (s4Source = S2): S3 -> S1, S2; S2 -> S4
        when(logRepository.findEpochRoute(3L)).thenReturn(Optional.of(new EpochRoute(3, 7, "S2")));
        assertEquals(List.of("S1", "S2"),
                senderFor("S3").activeDestinations(new NodeState("PRIMARY", 3, 7, 7, "READY")));
        assertEquals(List.of("S4"),
                senderFor("S2").activeDestinations(new NodeState("REPLICA", 3, 0, 7, "READY")));

        // 4. S3 promoted while S1 & S2 down (s4Source = S3): S3 -> S1, S2, S4; returning S2 -> none
        when(logRepository.findEpochRoute(7L)).thenReturn(Optional.of(new EpochRoute(7, 8, "S3")));
        assertEquals(List.of("S1", "S2", "S4"),
                senderFor("S3").activeDestinations(new NodeState("PRIMARY", 7, 8, 8, "READY")));
        assertEquals(List.of(),
                senderFor("S2").activeDestinations(new NodeState("REPLICA", 7, 0, 8, "READY")));

        // 5. S4 promoted while S1 & S2 down (s4Source = S4): S4 -> S1, S2, S3 (never self)
        when(logRepository.findEpochRoute(4L)).thenReturn(Optional.of(new EpochRoute(4, 9, "S4")));
        assertEquals(List.of("S1", "S2", "S3"),
                senderFor("S4").activeDestinations(new NodeState("PRIMARY", 4, 9, 9, "READY")));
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

    /**
     * T25: a node whose startup check has not finished ships nothing, even with a stored
     * {@code PRIMARY} / {@code READY}; an old primary must not push its log before it has compared
     * epochs with its peers (docs/thiet-ke.md, section 6 "Khởi động an toàn").
     */
    @Test void shipsNothingWhileStartupCheckRuns() {
        StartupGate gate = new StartupGate(new StartupCheckProperties(true));
        sender = senderFor("S1", gate, new ImmediateReplicationPolicy());
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 5, 5, "READY"));

        assertEquals(List.of(), sender.activeDestinations());
        assertFalse(sender.dispatchDestination("S2"));
        verifyNoInteractions(logRepository, progressRepository, transport, statusProbe);

        gate.open();
        assertEquals(List.of("S2", "S3"), sender.activeDestinations());
    }

    @Test void cutsS2AndS3CallsTo100EventsEvenWhenPolicySelectsMore() {
        sender = senderFor("S1", selectAll("S2", "S3"));
        for (String destination : List.of("S2", "S3")) {
            when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 150, 150, "READY"));
            when(progressRepository.find(destination)).thenReturn(
                    progressAt(destination, 0), progressAt(destination, 100), progressAt(destination, 150));
            List<CommittedEvent> all = events(1, 150);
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

    @Test void shipsWholeS4BatchInOneCallAbove100Events() {
        sender = senderFor("S2", selectAll("S4"));
        when(nodeState.read()).thenReturn(new NodeState("REPLICA", 1, 0, 130, "READY"));
        when(progressRepository.find("S4")).thenReturn(progressAt("S4", 0), progressAt("S4", 130));
        List<CommittedEvent> batch = events(1, 130);
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(batch);
        when(transport.applyEvents("S4", 1L, envelopes(batch)))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 130, "ok"));

        assertTrue(sender.dispatchDestination("S4"));

        verify(transport, times(1)).applyEvents(eq("S4"), eq(1L), any());
        verify(progressRepository).advanceAck("S4", 130L);
    }

    @Test void doesNotSendWhenPolicyBatchDoesNotStartRightAfterCursor() {
        sender = senderFor("S1", policy((afterSeq, candidates) -> List.of(candidates.get(1)), "S2"));
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 2, 2, "READY"));
        when(progressRepository.find("S2")).thenReturn(progressAt("S2", 0));
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 2));

        assertFalse(sender.dispatchDestination("S2"));

        verifyNoInteractions(transport);
    }

    @Test void doesNotShipToDestinationWithoutPolicy() {
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 5, 5, "READY"));

        assertFalse(sender.dispatchDestination("S3"));

        verifyNoInteractions(logRepository, progressRepository, transport);
    }

    @Test void findsPolicyDeclaredWithLowerCaseDestination() {
        sender = senderFor("S1", selectAll("s2"));
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 1, 1, "READY"));
        when(progressRepository.find("S2")).thenReturn(progressAt("S2", 0), progressAt("S2", 1));
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 1));
        when(transport.applyEvents(eq("S2"), eq(1L), any()))
                .thenReturn(new DeliveryReceipt(ApplyCode.APPLIED, 1, 1, "ok"));

        assertTrue(sender.dispatchDestination("s2"));

        verify(progressRepository).advanceAck("S2", 1L);
    }

    @Test void doesNotSendWhenPolicySelectsNothingFromFullRead() {
        sender = senderFor("S2", policy((afterSeq, candidates) -> List.of(), "S4"));
        when(nodeState.read()).thenReturn(new NodeState("REPLICA", 1, 0, 600, "READY"));
        when(progressRepository.find("S4")).thenReturn(progressAt("S4", 0));
        when(logRepository.findAfterSeq(0L, 500)).thenReturn(events(1, 500));

        assertFalse(sender.dispatchDestination("S4"));

        verifyNoInteractions(transport);
    }

    private static List<CommittedEvent> events(long fromSeq, long toSeq) {
        return LongStream.rangeClosed(fromSeq, toSeq)
                .mapToObj(seq -> new CommittedEvent(
                        new EventEnvelope(UUID.randomUUID(), 1, seq, EventType.STOCK_IN,
                                UUID.randomUUID(), 1, "{\"productCode\":\"P-01\",\"quantity\":1,\"voucherNo\":\"IN-1-" + seq + "\"}"),
                        NOW))
                .toList();
    }

    private static List<EventEnvelope> envelopes(List<CommittedEvent> logged) {
        return logged.stream().map(CommittedEvent::envelope).toList();
    }
}
