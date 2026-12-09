package edu.inventory.node.recovery;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.EpochStarted;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.EventPayload.StockOut;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.RecoveryDataCleared;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.recovery.OldPrimaryRecoveryService.LostUpdatesAnalysis;
import edu.inventory.node.recovery.OldPrimaryRecoveryService.RecoveryReport;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.replication.ReplicationTransportException;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link OldPrimaryRecoveryService}: step-down, next-epoch cutoff (T15, T24) and log-before-wipe ordering. */
class OldPrimaryRecoveryServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-10T08:00:00Z");

    private final EventCodec codec = new EventCodec();

    @Test void analyzesLostUpdatesUsingNextEpochStartSeqEvenWhenEpochSkipsNumbers() {
        EventEnvelope shared1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope shared2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope lost3 = codec.envelope(UUID.randomUUID(), 1, 3, UUID.randomUUID(),
                new StockIn("P-01", 50, "IN-1-3"));
        EventEnvelope lost4 = codec.envelope(UUID.randomUUID(), 1, 4, UUID.randomUUID(),
                new StockOut("P-01", 5, "OUT-1-4"));

        // S3 promoted to epoch 3 (skipping epoch 2), then S4 promoted to epoch 4 at seq 6.
        EventEnvelope epoch3Start = codec.envelope(UUID.randomUUID(), 3, 3, null, new EpochStarted("S3", "S3"));
        EventEnvelope epoch3Write = codec.envelope(UUID.randomUUID(), 3, 4, UUID.randomUUID(),
                new StockIn("P-01", 7, "IN-3-4"));
        EventEnvelope epoch3Write2 = codec.envelope(UUID.randomUUID(), 3, 5, UUID.randomUUID(),
                new StockOut("P-01", 2, "OUT-3-5"));
        EventEnvelope epoch4Start = codec.envelope(UUID.randomUUID(), 4, 6, null, new EpochStarted("S4", "S4"));

        LostUpdatesAnalysis analysis = OldPrimaryRecoveryService.analyzeLostUpdates(
                1L,
                List.of(shared1, shared2, lost3, lost4),
                List.of(shared1, shared2, epoch3Start, epoch3Write, epoch3Write2, epoch4Start));

        assertEquals(OptionalLong.of(3L), analysis.nextEpoch());
        assertEquals(OptionalLong.of(3L), analysis.cutoffStartSeq());
        assertEquals(List.of(lost3, lost4), analysis.lostUpdates());
    }

    @Test void analyzesLostUpdatesReturnsEmptyWhenNoWritesOccurredAfterCutoff() {
        EventEnvelope shared1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope shared2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope epoch2Start = codec.envelope(UUID.randomUUID(), 2, 3, null, new EpochStarted("S2", "S2"));

        LostUpdatesAnalysis analysis = OldPrimaryRecoveryService.analyzeLostUpdates(
                1L, List.of(shared1, shared2), List.of(shared1, shared2, epoch2Start));

        assertEquals(OptionalLong.of(2L), analysis.nextEpoch());
        assertEquals(OptionalLong.of(3L), analysis.cutoffStartSeq());
        assertTrue(analysis.lostUpdates().isEmpty());
    }

    @Test void analyzesLostUpdatesDetectsEarlierEventIdDivergence() {
        EventEnvelope shared1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope local2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope primary2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 10, "IN-1-2"));
        EventEnvelope epoch2Start = codec.envelope(UUID.randomUUID(), 2, 3, null, new EpochStarted("S2", "S2"));

        LostUpdatesAnalysis analysis = OldPrimaryRecoveryService.analyzeLostUpdates(
                1L, List.of(shared1, local2), List.of(shared1, primary2, epoch2Start));

        assertEquals(OptionalLong.of(2L), analysis.cutoffStartSeq());
        assertEquals(List.of(local2), analysis.lostUpdates());
    }

    @Test void stepsDownPrimaryImmediatelyOnHigherEpochAndIgnoresStaleOrReplica() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        when(nodeState.lockForWrite()).thenReturn(
                new NodeState("PRIMARY", 1, 5, 5, "READY"),
                new NodeState("PRIMARY", 2, 5, 5, "READY"),
                new NodeState("REPLICA", 1, 0, 5, "READY"));

        OldPrimaryRecoveryService service = service("S1", nodeState, mock(RecoveryRepository.class),
                mock(EventApplier.class), mock(InvariantRepository.class), id -> Optional.empty(),
                mock(ReplayFetchClient.class), openGate(), publisher);

        assertTrue(service.stepDownIfStale(2L, "S2", "ApplyEvents"));
        verify(nodeState).assignRole("REPLICA", "QUARANTINED");
        verify(publisher).publishEvent(new OldPrimarySteppedDown(1L, 2L));

        assertFalse(service.stepDownIfStale(2L, "S2", "ApplyEvents"));
        assertFalse(service.stepDownIfStale(3L, "S3", "GetStatus"));
    }

    @Test void logsLostUpdatesBeforeWipingDataThenReplaysAndReturnsReady() {
        EventEnvelope shared1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope lost2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 50, "IN-1-2"));
        EventEnvelope epoch2Start = codec.envelope(UUID.randomUUID(), 2, 2, null, new EpochStarted("S2", "S2"));
        EventEnvelope newWrite3 = codec.envelope(UUID.randomUUID(), 2, 3, UUID.randomUUID(),
                new StockIn("P-01", 7, "IN-2-3"));

        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState quarantined = new NodeState("REPLICA", 1, 2, 2, "QUARANTINED");
        NodeState restoringZero = new NodeState("REPLICA", 1, 0, 0, "RESTORING");
        NodeState restoringAt3 = new NodeState("REPLICA", 2, 0, 3, "RESTORING");
        NodeState readyAt3 = new NodeState("REPLICA", 2, 0, 3, "READY");
        when(nodeState.read()).thenReturn(quarantined, restoringAt3, readyAt3);
        when(nodeState.lockForWrite()).thenReturn(quarantined, restoringZero, restoringAt3);

        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        when(recoveryRepo.findAllOperationLogEvents()).thenReturn(List.of(shared1, lost2));
        EventApplier applier = mock(EventApplier.class);
        InvariantRepository invariantRepo = mock(InvariantRepository.class);
        when(invariantRepo.findViolations()).thenReturn(List.of());
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        PeerStatusClient peers = id -> "S2".equals(id)
                ? Optional.of(new PeerStatus("S2", "PRIMARY", 2, 3, 3, "READY"))
                : Optional.empty();
        ReplayFetchClient fetchClient = (source, requester, epoch, afterSeq, limit) -> switch ((int) afterSeq) {
            case 0 -> new FetchBatch(List.of(shared1, epoch2Start, newWrite3), 3);
            case 3 -> new FetchBatch(List.of(), 3);
            default -> throw new AssertionError("unexpected afterSeq=" + afterSeq);
        };

        OldPrimaryRecoveryService service = service("S1", nodeState, recoveryRepo, applier, invariantRepo,
                peers, fetchClient, openGate(), publisher);

        Logger logger = (Logger) LoggerFactory.getLogger(OldPrimaryRecoveryService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        Optional<RecoveryReport> report;
        try {
            report = service.recoverOnce();
        } finally {
            logger.detachAppender(appender);
        }

        assertTrue(report.isPresent());
        assertEquals(List.of(lost2), report.get().lostUpdates());
        assertEquals(2L, report.get().newEpoch());
        assertEquals(3L, report.get().replayedSeq());

        // Lost updates must be read and logged BEFORE clearing local tables.
        InOrder order = inOrder(recoveryRepo, nodeState, applier, invariantRepo);
        order.verify(recoveryRepo).findAllOperationLogEvents();
        order.verify(recoveryRepo).clearAllDataForReplay();
        order.verify(nodeState).resetForReplay();
        order.verify(applier).apply(shared1, NOW);
        order.verify(nodeState).markApplied(1);
        order.verify(applier).apply(epoch2Start, NOW);
        order.verify(nodeState).markApplied(2);
        order.verify(applier).apply(newWrite3, NOW);
        order.verify(nodeState).markApplied(3);
        order.verify(nodeState).advanceEpoch(2);
        order.verify(invariantRepo).findViolations();
        order.verify(nodeState).markReadyFromRestoring();

        verify(publisher).publishEvent(new RecoveryDataCleared());
        verify(publisher).publishEvent(new EventsCommitted(3));

        int lostLogIdx = -1;
        int clearedLogIdx = -1;
        for (int i = 0; i < appender.list.size(); i++) {
            ILoggingEvent ev = appender.list.get(i);
            String msg = ev.getFormattedMessage();
            if (ev.getLevel() == Level.WARN && msg.contains("LOST UPDATE ") && msg.contains(lost2.eventId().toString())) {
                lostLogIdx = i;
            }
            if (msg.contains("cleared old-primary data")) {
                clearedLogIdx = i;
            }
        }
        assertTrue(lostLogIdx >= 0, "lost update must be logged at WARN: " + appender.list);
        assertTrue(clearedLogIdx > lostLogIdx, "lost update must be logged before clearing data");
    }

    @Test void doesNotClearDataWhenFetchFromNewPrimaryFails() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        when(nodeState.read()).thenReturn(new NodeState("REPLICA", 1, 3, 3, "QUARANTINED"));
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        PeerStatusClient peers = id -> "S2".equals(id)
                ? Optional.of(new PeerStatus("S2", "PRIMARY", 2, 4, 4, "READY"))
                : Optional.empty();
        ReplayFetchClient failingFetch = (source, requester, epoch, afterSeq, limit) -> {
            throw new ReplicationTransportException("S2", "UNAVAILABLE", "new primary unreachable", null);
        };

        OldPrimaryRecoveryService service = service("S1", nodeState, recoveryRepo, mock(EventApplier.class),
                mock(InvariantRepository.class), peers, failingFetch, openGate(),
                mock(ApplicationEventPublisher.class));

        assertTrue(service.recoverOnce().isEmpty());
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(nodeState, never()).resetForReplay();
    }

    @Test void ignoresQuarantinedReplicaWhenNoStrictlyNewerPrimaryExists() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        when(nodeState.read()).thenReturn(new NodeState("REPLICA", 2, 0, 5, "QUARANTINED"));
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        PeerStatusClient peers = id -> "S2".equals(id)
                ? Optional.of(new PeerStatus("S2", "PRIMARY", 2, 5, 5, "READY"))
                : Optional.empty();
        ReplayFetchClient fetchClient = mock(ReplayFetchClient.class);

        OldPrimaryRecoveryService service = service("S1", nodeState, recoveryRepo, mock(EventApplier.class),
                mock(InvariantRepository.class), peers, fetchClient, openGate(),
                mock(ApplicationEventPublisher.class));

        assertTrue(service.recoverOnce().isEmpty());
        verify(fetchClient, never()).fetchEvents(any(), any(), anyLong(), anyLong(), anyInt());
        verify(recoveryRepo, never()).clearAllDataForReplay();
    }

    private OldPrimaryRecoveryService service(String id, NodeStateRepository nodeState, RecoveryRepository recoveryRepo,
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
        return new OldPrimaryRecoveryService(
                new NodeProperties(id, "PRIMARY", 9101),
                nodeState, recoveryRepo, applier, invariantRepo, peers, fetchClient,
                gate, Clock.fixed(NOW, ZoneOffset.UTC), publisher, txManager);
    }

    private static StartupGate openGate() {
        return new StartupGate(new StartupCheckProperties(false));
    }
}
