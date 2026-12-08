package edu.inventory.node.recovery;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.node.config.NodeProperties;
import edu.inventory.node.config.StartupCheckProperties;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.StartupGate;
import edu.inventory.node.recovery.PeerStatusClient.PeerStatus;
import edu.inventory.node.recovery.PromoteService.PromotePreconditionException;
import edu.inventory.node.recovery.PromoteService.PromoteResult;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link PromoteService}: per-node epoch allocation (T24), safety checks and S4 routing. */
class PromoteServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-01T08:00:00Z");

    @Test void assignsUniqueDisjointEpochPerNodeRemainder() {
        assertEquals(5L, PromoteService.nextEpochForNode(1, PromoteService.epochRemainderFor("S1")));
        assertEquals(2L, PromoteService.nextEpochForNode(1, PromoteService.epochRemainderFor("S2")));
        assertEquals(3L, PromoteService.nextEpochForNode(1, PromoteService.epochRemainderFor("S3")));
        assertEquals(4L, PromoteService.nextEpochForNode(1, PromoteService.epochRemainderFor("S4")));

        // T24: S2 got epoch 2 while S3 only knew epoch 1 -> S3 still gets epoch 3 (> 1, 3 % 4 == 3), never 2
        assertEquals(3L, PromoteService.nextEpochForNode(1, PromoteService.epochRemainderFor("S3")));
        // Next promote of S2 after seeing epoch 3 -> 6 (6 % 4 == 2)
        assertEquals(6L, PromoteService.nextEpochForNode(3, PromoteService.epochRemainderFor("S2")));
        // Next promote of S4 after seeing epoch 4 -> 8 (8 % 4 == 0)
        assertEquals(8L, PromoteService.nextEpochForNode(4, PromoteService.epochRemainderFor("S4")));
    }

    @Test void promotesUsingHighestEpochKnownFromPeersAndSelectsS4Source() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        NodeState initial = new NodeState("REPLICA", 1, 0, 10, "READY");
        when(repo.read()).thenReturn(initial);
        when(repo.lockForWrite()).thenReturn(initial);
        when(repo.issueNextSeq()).thenReturn(new IssuedSeq(3, 11));

        EventApplier applier = mock(EventApplier.class);
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        PeerStatusClient peers = id -> switch (id) {
            case "S2" -> Optional.of(new PeerStatus("S2", "REPLICA", 1, 0, 10, "READY"));
            case "S4" -> Optional.of(new PeerStatus("S4", "REPLICA", 2, 0, 10, "RESTORING"));
            default -> Optional.empty();
        };
        PromoteService service = new PromoteService(
                new NodeProperties("S3", "REPLICA", 9103), repo, new EventCodec(), applier,
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC), publisher, openGate());

        PromoteResult result = service.promote(1);

        assertEquals(new PromoteResult("S3", 3, 11, "S2"), result);
        verify(repo).promoteToPrimary(3);
        ArgumentCaptor<EventEnvelope> eventCaptor = ArgumentCaptor.forClass(EventEnvelope.class);
        verify(applier).apply(eventCaptor.capture(), eq(NOW));
        assertEquals("{\"primaryNodeId\":\"S3\",\"s4SourceNodeId\":\"S2\"}", eventCaptor.getValue().payloadJson());
        verify(publisher).publishEvent(new EventsCommitted(11));
    }

    @Test void fallsBackToPromotedPrimaryAsS4SourceWhenS2IsDownOrNotReady() {
        assertEquals("S3", PromoteService.selectS4Source("S3", Map.of()));
        assertEquals("S3", PromoteService.selectS4Source("S3", Map.of(
                "S2", new PeerStatus("S2", "REPLICA", 1, 0, 5, "QUARANTINED"))));
        assertEquals("S2", PromoteService.selectS4Source("S2", Map.of()));
        assertEquals("S4", PromoteService.selectS4Source("S4", Map.of(
                "S2", new PeerStatus("S2", "REPLICA", 1, 0, 5, "READY"))));
    }

    @Test void rejectsPromoteWhenActivePrimaryAtCurrentOrHigherEpochResponds() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        when(repo.read()).thenReturn(new NodeState("REPLICA", 1, 0, 5, "READY"));
        PeerStatusClient peers = id -> "S1".equals(id)
                ? Optional.of(new PeerStatus("S1", "PRIMARY", 1, 5, 5, "READY"))
                : Optional.empty();
        PromoteService service = new PromoteService(
                new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC), mock(ApplicationEventPublisher.class),
                openGate());

        assertThrows(PromotePreconditionException.class, () -> service.promote(1));
        verify(repo, never()).promoteToPrimary(any(Long.class));
    }

    @Test void warnsAboutEventsLeftOutWhenNonReadyPeerIsAhead() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        NodeState initial = new NodeState("REPLICA", 1, 0, 10, "READY");
        when(repo.read()).thenReturn(initial);
        when(repo.lockForWrite()).thenReturn(initial);
        when(repo.issueNextSeq()).thenReturn(new IssuedSeq(2, 11));
        PeerStatusClient peers = id -> "S1".equals(id)
                ? Optional.of(new PeerStatus("S1", "PRIMARY", 1, 15, 15, "QUARANTINED"))
                : Optional.empty();
        PromoteService service = new PromoteService(
                new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC), mock(ApplicationEventPublisher.class),
                openGate());
        Logger logger = (Logger) LoggerFactory.getLogger(PromoteService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            service.promote(1);
        } finally {
            logger.detachAppender(appender);
        }

        assertTrue(appender.list.stream().anyMatch(e -> e.getLevel() == Level.WARN
                && e.getFormattedMessage().contains("S1") && e.getFormattedMessage().contains("applied=15")
                && e.getFormattedMessage().contains("applied 10")), appender.list.toString());
    }

    /** An old PRIMARY ahead but not serving cannot be promoted instead, so it must not block the promote. */
    @Test void warnsInsteadOfRejectingWhenReadyPeerAheadIsAnOldPrimary() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        NodeState initial = new NodeState("REPLICA", 1, 0, 10, "READY");
        when(repo.read()).thenReturn(initial);
        when(repo.lockForWrite()).thenReturn(initial);
        when(repo.issueNextSeq()).thenReturn(new IssuedSeq(5, 11));
        PeerStatusClient peers = id -> switch (id) {
            case "S2" -> Optional.of(new PeerStatus("S2", "PRIMARY", 2, 11, 11, "QUARANTINED"));
            case "S3" -> Optional.of(new PeerStatus("S3", "PRIMARY", 1, 12, 12, "READY"));
            default -> Optional.empty();
        };
        PromoteService service = new PromoteService(
                new NodeProperties("S1", "REPLICA", 9101), repo, new EventCodec(), mock(EventApplier.class),
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC), mock(ApplicationEventPublisher.class),
                openGate());
        Logger logger = (Logger) LoggerFactory.getLogger(PromoteService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        PromoteResult result;
        try {
            result = service.promote(1);
        } finally {
            logger.detachAppender(appender);
        }

        assertEquals(new PromoteResult("S1", 5, 11, "S1"), result);
        assertTrue(appender.list.stream().anyMatch(e -> e.getLevel() == Level.WARN
                && e.getFormattedMessage().contains("S3") && e.getFormattedMessage().contains("role=PRIMARY")
                && e.getFormattedMessage().contains("applied=12")), appender.list.toString());
    }

    @Test void rejectsPromoteWhenReadyReplicaPeerIsAhead() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        NodeState initial = new NodeState("REPLICA", 1, 0, 10, "READY");
        when(repo.read()).thenReturn(initial);
        PeerStatusClient peers = id -> "S3".equals(id)
                ? Optional.of(new PeerStatus("S3", "REPLICA", 1, 12, 12, "READY"))
                : Optional.empty();
        PromoteService service = new PromoteService(
                new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC), mock(ApplicationEventPublisher.class),
                openGate());

        PromotePreconditionException error = assertThrows(PromotePreconditionException.class, () -> service.promote(1));

        assertTrue(error.getMessage().contains("READY peer S3 is ahead"), error.getMessage());
        verify(repo, never()).lockForWrite();
    }

    @Test void ignoresStalePrimaryFromLowerEpochWhenPromoting() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        NodeState initial = new NodeState("REPLICA", 2, 0, 10, "READY");
        when(repo.read()).thenReturn(initial);
        when(repo.lockForWrite()).thenReturn(initial);
        when(repo.issueNextSeq()).thenReturn(new IssuedSeq(3, 11));
        PeerStatusClient peers = id -> "S1".equals(id)
                ? Optional.of(new PeerStatus("S1", "PRIMARY", 1, 8, 8, "READY"))
                : Optional.empty();
        PromoteService service = new PromoteService(
                new NodeProperties("S3", "REPLICA", 9103), repo, new EventCodec(), mock(EventApplier.class),
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC), mock(ApplicationEventPublisher.class),
                openGate());

        PromoteResult result = service.promote(2);

        assertEquals(new PromoteResult("S3", 3, 11, "S3"), result);
    }

    @Test void rejectsQuarantinedOrRestoringCandidateWithUnavailable() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        when(repo.read()).thenReturn(new NodeState("REPLICA", 1, 0, 5, "QUARANTINED"));
        PromoteService service = new PromoteService(
                new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                id -> Optional.empty(), immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC),
                mock(ApplicationEventPublisher.class), openGate());

        assertThrows(NodeUnavailableException.class, () -> service.promote(1));
    }

    @Test void throwsUnavailableWhenPeerQueryFailsOrIsInterrupted() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        when(repo.read()).thenReturn(new NodeState("REPLICA", 1, 0, 5, "READY"));

        PeerStatusClient failingPeers = id -> {
            throw new IllegalStateException("unexpected client failure");
        };
        PromoteService failingService = new PromoteService(
                new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                failingPeers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC),
                mock(ApplicationEventPublisher.class), openGate());
        assertThrows(NodeUnavailableException.class, () -> failingService.promote(1));
        verify(repo, never()).promoteToPrimary(any(Long.class));

        Thread.currentThread().interrupt();
        try {
            PromoteService interruptedService = new PromoteService(
                    new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                    id -> Optional.empty(), immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC),
                    mock(ApplicationEventPublisher.class), openGate());
            assertThrows(NodeUnavailableException.class, () -> interruptedService.promote(1));
            assertTrue(Thread.currentThread().isInterrupted());
            verify(repo, never()).promoteToPrimary(any(Long.class));
        } finally {
            Thread.interrupted();
        }
    }

    @Test void rejectsPromoteWithUnavailableWhileStartupGateClosed() {
        NodeStateRepository repo = mock(NodeStateRepository.class);
        PeerStatusClient peers = mock(PeerStatusClient.class);
        PromoteService service = new PromoteService(
                new NodeProperties("S2", "REPLICA", 9102), repo, new EventCodec(), mock(EventApplier.class),
                peers, immediateTx(), Clock.fixed(NOW, ZoneOffset.UTC),
                mock(ApplicationEventPublisher.class), new StartupGate(new StartupCheckProperties(true)));

        assertThrows(NodeUnavailableException.class, () -> service.promote(1));
        verify(repo, never()).read();
        verify(peers, never()).fetchStatus(any());
        verify(repo, never()).promoteToPrimary(any(Long.class));
    }

    private static StartupGate openGate() {
        return new StartupGate(new StartupCheckProperties(false));
    }

    private static TransactionTemplate immediateTx() {
        return new TransactionTemplate() {
            @Override public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(mock(TransactionStatus.class));
            }
        };
    }
}
