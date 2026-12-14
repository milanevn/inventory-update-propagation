package edu.inventory.node.recovery;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventFetchTransport.FetchBatch;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload.EpochStarted;
import edu.inventory.node.core.EventPayload.ProductCreated;
import edu.inventory.node.core.EventPayload.StockIn;
import edu.inventory.node.core.EventPayload.StockOut;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.RecoveryDataCleared;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.recovery.OldPrimaryRecoveryService.LostUpdatesAnalysis;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.replication.ReplicationTransportException;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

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
                mock(ReplayFetchClient.class), openGate(), publisher);

        assertTrue(service.stepDownIfStale(2L, "S2", "ApplyEvents"));
        verify(nodeState).assignRole("REPLICA", "QUARANTINED");
        verify(publisher).publishEvent(new OldPrimarySteppedDown(1L, 2L));

        assertFalse(service.stepDownIfStale(2L, "S2", "ApplyEvents"));
        assertFalse(service.stepDownIfStale(3L, "S3", "GetStatus"));
    }

    @Test void logsLostUpdatesBeforeWipingDataAndMarkingRestoring() {
        EventEnvelope shared1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        EventEnvelope lost2 = codec.envelope(UUID.randomUUID(), 1, 2, UUID.randomUUID(),
                new StockIn("P-01", 50, "IN-1-2"));
        EventEnvelope epoch2Start = codec.envelope(UUID.randomUUID(), 2, 2, null, new EpochStarted("S2", "S2"));
        EventEnvelope newWrite3 = codec.envelope(UUID.randomUUID(), 2, 3, UUID.randomUUID(),
                new StockIn("P-01", 7, "IN-2-3"));

        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState quarantined = new NodeState("REPLICA", 1, 2, 2, "QUARANTINED");
        when(nodeState.lockForWrite()).thenReturn(quarantined);

        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        when(recoveryRepo.findAllOperationLogEvents()).thenReturn(List.of(shared1, lost2));
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        PeerStatus primary = new PeerStatus("S2", "PRIMARY", 2, 3, 3, "READY");
        ReplayFetchClient fetchClient = (source, requester, epoch, afterSeq, limit) -> {
            assertEquals(0L, afterSeq);
            return new FetchBatch(List.of(shared1, epoch2Start, newWrite3), 3);
        };

        OldPrimaryRecoveryService service = service("S1", nodeState, recoveryRepo, fetchClient, openGate(), publisher);

        Logger logger = (Logger) LoggerFactory.getLogger(OldPrimaryRecoveryService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        Optional<LostUpdatesAnalysis> analysis;
        try {
            analysis = service.prepareForReplay(quarantined, primary);
        } finally {
            logger.detachAppender(appender);
        }

        assertTrue(analysis.isPresent());
        assertEquals(OptionalLong.of(2L), analysis.get().nextEpoch());
        assertEquals(OptionalLong.of(2L), analysis.get().cutoffStartSeq());
        assertEquals(List.of(lost2), analysis.get().lostUpdates());

        // Lost updates must be read and logged BEFORE clearing local tables.
        InOrder order = inOrder(recoveryRepo, nodeState);
        order.verify(recoveryRepo).findAllOperationLogEvents();
        order.verify(recoveryRepo).clearAllDataForReplay();
        order.verify(nodeState).resetForReplay();
        verify(publisher).publishEvent(new RecoveryDataCleared());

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
        NodeState quarantined = new NodeState("REPLICA", 1, 3, 3, "QUARANTINED");
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        PeerStatus primary = new PeerStatus("S2", "PRIMARY", 2, 4, 4, "READY");
        ReplayFetchClient failingFetch = (source, requester, epoch, afterSeq, limit) -> {
            throw new ReplicationTransportException("S2", "UNAVAILABLE", "new primary unreachable", null);
        };

        OldPrimaryRecoveryService service = service("S1", nodeState, recoveryRepo, failingFetch,
                openGate(), mock(ApplicationEventPublisher.class));

        assertTrue(service.prepareForReplay(quarantined, primary).isEmpty());
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(nodeState, never()).resetForReplay();
    }

    @Test void waitsWithoutClearingWhenPolicyStillHoldsNextEpochStart() {
        EventEnvelope shared1 = codec.envelope(UUID.randomUUID(), 1, 1, UUID.randomUUID(),
                new ProductCreated("P-01", "Laptop", "pcs"));
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        NodeState quarantined = new NodeState("REPLICA", 1, 2, 2, "QUARANTINED");
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        when(recoveryRepo.findAllOperationLogEvents()).thenReturn(List.of(shared1));
        PeerStatus primary = new PeerStatus("S2", "PRIMARY", 2, 3, 3, "READY");
        // S3/S4 policy returns only seq 1 (high_watermark_seq=1 < primary.lastAppliedSeq=3), holding back EPOCH_START.
        ReplayFetchClient delayedFetch = (source, requester, epoch, afterSeq, limit) ->
                new FetchBatch(List.of(shared1), 1);

        OldPrimaryRecoveryService service = service("S3", nodeState, recoveryRepo, delayedFetch,
                openGate(), mock(ApplicationEventPublisher.class));

        assertTrue(service.prepareForReplay(quarantined, primary).isEmpty());
        verify(recoveryRepo, never()).clearAllDataForReplay();
        verify(nodeState, never()).resetForReplay();
    }

    @Test void ignoresNormalReplicaWithoutIssuedSeqAndSameEpochPrimary() {
        NodeStateRepository nodeState = mock(NodeStateRepository.class);
        RecoveryRepository recoveryRepo = mock(RecoveryRepository.class);
        ReplayFetchClient fetchClient = mock(ReplayFetchClient.class);
        PeerStatus primaryEpoch2 = new PeerStatus("S2", "PRIMARY", 2, 5, 5, "READY");

        OldPrimaryRecoveryService service = service("S3", nodeState, recoveryRepo, fetchClient,
                openGate(), mock(ApplicationEventPublisher.class));

        // Normal replica (last_issued_seq = 0) at lower epoch must not run old-primary lost-updates flow.
        assertTrue(service.prepareForReplay(new NodeState("REPLICA", 1, 0, 4, "QUARANTINED"), primaryEpoch2).isEmpty());
        // Same-epoch primary is not strictly newer.
        assertTrue(service.prepareForReplay(new NodeState("REPLICA", 2, 5, 5, "QUARANTINED"), primaryEpoch2).isEmpty());

        verify(fetchClient, never()).fetchEvents(any(), any(), anyLong(), anyLong(), anyInt());
        verify(recoveryRepo, never()).clearAllDataForReplay();
    }

    private OldPrimaryRecoveryService service(String id, NodeStateRepository nodeState, RecoveryRepository recoveryRepo,
                                              ReplayFetchClient fetchClient, StartupGate gate,
                                              ApplicationEventPublisher publisher) {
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
                nodeState, recoveryRepo, fetchClient, gate, publisher, txManager);
    }

    private static StartupGate openGate() {
        return new StartupGate(new StartupCheckProperties(false));
    }
}
