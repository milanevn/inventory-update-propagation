package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.EpochStarted;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.RecoveryDataCleared;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.recovery.OldPrimaryRecoveryService.LostUpdatesAnalysis;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.replication.ReplicationTransportException;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link ReplayService}: state transitions, multi-page FetchEvents, interruption and failure paths. */
class ReplayServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-08T08:00:00Z");

    private final EventCodec codec = new EventCodec();

    @Test void ignoresPrimaryEvenWhenQuarantinedOrRestoring() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        when(nodeState.read()).thenReturn(new NodeState("PRIMARY", 1, 5, 5, "QUARANTINED"));
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        ReplayFetchClient fetchClient = mock(ReplayFetchClient.class);

        ReplayService service = service("S1", nodeState, recoveryRepo, mock(EventApplier.class),
                mock(InvariantRepository.class), id -> Optional.empty(), fetchClient,
                openGate(), mock(ApplicationEventPublisher.class));

        assertFalse(service.recoverOnce());
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(fetchClient, never()).fetchEvents(any(), any(), anyLong(), anyLong(), anyInt());
    }

    @Test void quarantinedReplicaWaitsUntilServingPrimaryIsReachable() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        when(nodeState.read()).thenReturn(new NodeState("REPLICA", 2, 0, 5, "QUARANTINED"));
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        // Only a QUARANTINED primary or lower-epoch stale primary answers: not a serving primary at >= epoch 2.
        PeerStatusClient peers = id -> switch (id) {
            case "S1" -> Optional.of(new PeerStatus("S1", "PRIMARY", 1, 5, 5, "READY"));
            case "S2" -> Optional.of(new PeerStatus("S2", "PRIMARY", 2, 7, 7, "QUARANTINED"));
            default -> Optional.empty();
        };

        ReplayService service = service("S3", nodeState, recoveryRepo, mock(EventApplier.class),
                mock(InvariantRepository.class), peers, mock(ReplayFetchClient.class),
                openGate(), mock(ApplicationEventPublisher.class));

        assertFalse(service.recoverOnce());
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(nodeState, never()).resetForReplay();
    }

    @Test void quarantinedReplicaClearsTablesReplaysPagesAndReturnsReadyWhenInvariantHolds() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState quarantined = new NodeState("REPLICA", 1, 0, 4, "QUARANTINED");
        NodeState restoringZero = new NodeState("REPLICA", 1, 0, 0, "RESTORING");
        NodeState restoringAfterPage1 = new NodeState("REPLICA", 1, 0, 2, "RESTORING");
        NodeState restoringDone = new NodeState("REPLICA", 2, 0, 3, "RESTORING");
        when(nodeState.read()).thenReturn(quarantined, restoringZero, restoringAfterPage1);
        when(nodeState.lockForWrite()).thenReturn(quarantined, restoringZero, restoringAfterPage1, restoringDone);

        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        EventApplier applier = mock(EventApplier.class);
        InvariantRepository invariantRepo = mock(InvariantRepository.class);
        when(invariantRepo.findViolations()).thenReturn(List.of());
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);

        PeerStatusClient peers = id -> "S2".equals(id)
                ? Optional.of(new PeerStatus("S2", "PRIMARY", 2, 3, 3, "READY"))
                : Optional.empty();

        EventEnvelope e1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope e2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope e3 = codec.envelope(UUID.randomUUID(), 2, 3, null,
                new EpochStarted("S2", "S2"));

        ReplayFetchClient fetchClient = (source, requester, epoch, afterSeq, limit) -> switch ((int) afterSeq) {
            case 0 -> new FetchBatch(List.of(e1, e2), 3);
            case 2 -> new FetchBatch(List.of(e3), 3);
            default -> throw new AssertionError("unexpected afterSeq=" + afterSeq);
        };

        ReplayService service = service("S3", nodeState, recoveryRepo, applier, invariantRepo,
                peers, fetchClient, openGate(), publisher);

        assertTrue(service.recoverOnce());

        InOrder order = inOrder(recoveryRepo, nodeState, applier, invariantRepo);
        order.verify(recoveryRepo).clearAllDataForReplay();
        order.verify(nodeState).resetForReplay();
        order.verify(applier).apply(e1, NOW);
        order.verify(nodeState).markApplied(1);
        order.verify(applier).apply(e2, NOW);
        order.verify(nodeState).markApplied(2);
        order.verify(applier).apply(e3, NOW);
        order.verify(nodeState).markApplied(3);
        order.verify(nodeState).advanceEpoch(2);
        order.verify(invariantRepo).findViolations();
        order.verify(nodeState).markReadyFromRestoring();

        verify(publisher).publishEvent(new RecoveryDataCleared());
        verify(publisher).publishEvent(new EventsCommitted(3));
    }

    @Test void resumesRestoringWithoutClearingTablesWhenFetchFailsMidReplay() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState restoringAt1 = new NodeState("REPLICA", 1, 0, 1, "RESTORING");
        when(nodeState.read()).thenReturn(restoringAt1);
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        PeerStatusClient peers = id -> "S1".equals(id)
                ? Optional.of(new PeerStatus("S1", "PRIMARY", 1, 2, 2, "READY"))
                : Optional.empty();
        ReplayFetchClient failingFetch = (source, requester, epoch, afterSeq, limit) -> {
            throw new ReplicationTransportException("S1", "UNAVAILABLE", "primary down", null);
        };

        ReplayService service = service("S3", nodeState, recoveryRepo, mock(EventApplier.class),
                mock(InvariantRepository.class), peers, failingFetch, openGate(), mock(ApplicationEventPublisher.class));

        assertFalse(service.recoverOnce());
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(nodeState, never()).resetForReplay();
        verify(nodeState, never()).markReadyFromRestoring();
    }

    @Test void reQuarantinesWhenInvariantCheckFailsAfterReplay() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState restoringAt0 = new NodeState("REPLICA", 1, 0, 0, "RESTORING");
        when(nodeState.read()).thenReturn(restoringAt0);
        when(nodeState.lockForWrite()).thenReturn(restoringAt0);
        InvariantRepository invariantRepo = mock(InvariantRepository.class);
        when(invariantRepo.findViolations()).thenReturn(List.of(
                new InvariantViolation("P-01", 99L, BigDecimal.TEN, BigDecimal.ZERO)));
        PeerStatusClient peers = id -> "S1".equals(id)
                ? Optional.of(new PeerStatus("S1", "PRIMARY", 1, 0, 0, "READY"))
                : Optional.empty();
        ReplayFetchClient emptyFetch = (source, requester, epoch, afterSeq, limit) -> new FetchBatch(List.of(), 0);

        ReplayService service = service("S3", nodeState, mock(RecoveryRepository.class), mock(EventApplier.class),
                invariantRepo, peers, emptyFetch, openGate(), mock(ApplicationEventPublisher.class));

        assertFalse(service.recoverOnce());
        verify(nodeState).markQuarantined();
        verify(nodeState, never()).markReadyFromRestoring();
    }

    @Test void doesNothingWhileStartupGateClosed() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        ReplayService service = service("S3", nodeState, mock(RecoveryRepository.class), mock(EventApplier.class),
                mock(InvariantRepository.class), id -> Optional.empty(), mock(ReplayFetchClient.class),
                new StartupGate(new StartupCheckProperties(true)), mock(ApplicationEventPublisher.class));

        assertFalse(service.recoverOnce());
        verify(nodeState, never()).read();
    }

    @Test void delegatesSteppedDownOldPrimaryToOldPrimaryRecoveryBeforeReplaying() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState quarantined = new NodeState("REPLICA", 1, 4, 4, "QUARANTINED");
        NodeState restoringZero = new NodeState("REPLICA", 1, 0, 0, "RESTORING");
        NodeState restoringAt2 = new NodeState("REPLICA", 2, 0, 2, "RESTORING");
        when(nodeState.read()).thenReturn(quarantined, restoringZero);
        when(nodeState.lockForWrite()).thenReturn(restoringZero, restoringAt2);

        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        EventApplier applier = mock(EventApplier.class);
        InvariantRepository invariantRepo = mock(InvariantRepository.class);
        when(invariantRepo.findViolations()).thenReturn(List.of());
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);

        PeerStatus primary = new PeerStatus("S2", "PRIMARY", 2, 2, 2, "READY");
        PeerStatusClient peers = id -> "S2".equals(id) ? Optional.of(primary) : Optional.empty();
        OldPrimaryRecoveryService oldPrimary = mock(OldPrimaryRecoveryService.class);
        when(oldPrimary.prepareForReplay(quarantined, primary))
                .thenReturn(Optional.of(new LostUpdatesAnalysis(OptionalLong.of(2L), OptionalLong.of(2L), List.of())));

        EventEnvelope e1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope e2 = codec.envelope(UUID.randomUUID(), 2, 2, null, new EpochStarted("S2", "S2"));
        ReplayFetchClient fetchClient = (source, requester, epoch, afterSeq, limit) ->
                new FetchBatch(List.of(e1, e2), 2);

        ReplayService service = service("S1", nodeState, recoveryRepo, oldPrimary, applier, invariantRepo,
                peers, fetchClient, openGate(), publisher);

        assertTrue(service.recoverOnce());

        verify(oldPrimary).prepareForReplay(quarantined, primary);
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(applier).apply(e1, NOW);
        verify(applier).apply(e2, NOW);
        verify(nodeState).markReadyFromRestoring();
    }

    @Test void doesNotReplayWhenOldPrimaryPreparationDefers() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState quarantined = new NodeState("REPLICA", 1, 4, 4, "QUARANTINED");
        when(nodeState.read()).thenReturn(quarantined);
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        ReplayFetchClient fetchClient = mock(ReplayFetchClient.class);
        PeerStatus primary = new PeerStatus("S2", "PRIMARY", 2, 5, 5, "READY");
        PeerStatusClient peers = id -> "S2".equals(id) ? Optional.of(primary) : Optional.empty();
        OldPrimaryRecoveryService oldPrimary = mock(OldPrimaryRecoveryService.class);
        when(oldPrimary.prepareForReplay(quarantined, primary)).thenReturn(Optional.empty());

        ReplayService service = service("S1", nodeState, recoveryRepo, oldPrimary, mock(EventApplier.class),
                mock(InvariantRepository.class), peers, fetchClient, openGate(),
                mock(ApplicationEventPublisher.class));

        assertFalse(service.recoverOnce());
        verify(oldPrimary).prepareForReplay(quarantined, primary);
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(nodeState, never()).resetForReplay();
        verify(fetchClient, never()).fetchEvents(any(), any(), anyLong(), anyLong(), anyInt());
    }

    @Test void advancesEpochToPrimaryEpochOnFinishRecoveryWhenEventsDidNotCarryHigherEpoch() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState restoringAt0 = new NodeState("REPLICA", 1, 0, 0, "RESTORING");
        when(nodeState.read()).thenReturn(restoringAt0);
        when(nodeState.lockForWrite()).thenReturn(restoringAt0);
        InvariantRepository invariantRepo = mock(InvariantRepository.class);
        when(invariantRepo.findViolations()).thenReturn(List.of());
        PeerStatusClient peers = id -> "S2".equals(id)
                ? Optional.of(new PeerStatus("S2", "PRIMARY", 2, 0, 0, "READY"))
                : Optional.empty();
        ReplayFetchClient emptyFetch = (source, requester, epoch, afterSeq, limit) -> new FetchBatch(List.of(), 0);

        ReplayService service = service("S3", nodeState, mock(RecoveryRepository.class), mock(EventApplier.class),
                invariantRepo, peers, emptyFetch, openGate(), mock(ApplicationEventPublisher.class));

        assertTrue(service.recoverOnce());
        verify(nodeState).advanceEpoch(2L);
        verify(nodeState).markReadyFromRestoring();
    }

    private ReplayService service(String id, NodeStateRepository nodeState, RecoveryRepository recoveryRepo,
                                  EventApplier applier, InvariantRepository invariantRepo,
                                  PeerStatusClient peers, ReplayFetchClient fetchClient,
                                  StartupGate gate, ApplicationEventPublisher publisher) {
        return service(id, nodeState, recoveryRepo, mock(OldPrimaryRecoveryService.class), applier,
                invariantRepo, peers, fetchClient, gate, publisher);
    }

    private ReplayService service(String id, NodeStateRepository nodeState, RecoveryRepository recoveryRepo,
                                  OldPrimaryRecoveryService oldPrimaryRecoveryService,
                                  EventApplier applier, InvariantRepository invariantRepo,
                                  PeerStatusClient peers, ReplayFetchClient fetchClient,
                                  StartupGate gate, ApplicationEventPublisher publisher) {
        PlatformTransactionManager txManager = new PlatformTransactionManager() {
            @Override public TransactionStatus getTransaction(org.springframework.transaction.TransactionDefinition def) {
                return new SimpleTransactionStatus();
            }

            @Override public void commit(TransactionStatus status) {
            }

            @Override public void rollback(TransactionStatus status) {
            }
        };
        return new ReplayService(
                new NodeProperties(id, "REPLICA", 9103),
                nodeState, recoveryRepo, oldPrimaryRecoveryService, applier, invariantRepo, peers, fetchClient,
                gate, Clock.fixed(NOW, ZoneOffset.UTC), publisher, txManager);
    }

    private static StartupGate openGate() {
        return new StartupGate(new StartupCheckProperties(false));
    }
}
