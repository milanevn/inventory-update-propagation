package edu.inventory.node.policy;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventCodec.PolicyUpdateResult;
import edu.inventory.node.core.EventPayload.PolicyChanged;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.InvalidRequestException;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.NotPrimaryException;
import edu.inventory.node.core.PolicyParameter;
import edu.inventory.node.core.ProcessedRequestRepository;
import edu.inventory.node.core.ProcessedRequestRepository.StoredRequest;
import edu.inventory.node.core.StartupGate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.Optional;
import java.util.UUID;

/** Primary write path for runtime policy changes; history remains in {@code operation_log}. */
@Service
public class PolicyUpdateService {
    private static final Logger log = LoggerFactory.getLogger(PolicyUpdateService.class);
    private final NodeStateRepository nodeState;
    private final ProcessedRequestRepository processedRequests;
    private final PolicyConfigurationRepository configuration;
    private final EventApplier applier;
    private final EventCodec codec;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final StartupGate startupGate;

    public PolicyUpdateService(NodeStateRepository nodeState, ProcessedRequestRepository processedRequests,
                               PolicyConfigurationRepository configuration, EventApplier applier, EventCodec codec,
                               Clock clock, ApplicationEventPublisher publisher, StartupGate startupGate) {
        this.nodeState = nodeState;
        this.processedRequests = processedRequests;
        this.configuration = configuration;
        this.applier = applier;
        this.codec = codec;
        this.clock = clock;
        this.publisher = publisher;
        this.startupGate = startupGate;
    }

    @Transactional
    public PolicyUpdateResult update(UUID requestId, PolicyParameter parameter, int newValue) {
        if (requestId == null) throw new InvalidRequestException("admin_request_id must be a UUID");
        if (parameter == null || !parameter.accepts(newValue))
            throw new InvalidRequestException("invalid policy value " + parameter + "=" + newValue);

        NodeState state = nodeState.lockForWrite();
        startupGate.requireOpen();
        NodeUnavailableException.requireReady(state.status());
        if (!"PRIMARY".equals(state.role())) throw new NotPrimaryException("node is not the primary: " + state.role());

        String requestPayload = codec.policyRequestPayload(parameter, newValue);
        Optional<StoredRequest> stored = processedRequests.find(requestId, requestPayload);
        if (stored.isPresent()) {
            if (!stored.get().sameRequest())
                throw new InvalidRequestException("admin_request_id was used for a different request");
            return codec.policyUpdateResult(stored.get().responsePayload());
        }

        long version = configuration.currentVersion() + 1;
        IssuedSeq issued = nodeState.issueNextSeq();
        EventEnvelope event = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(), requestId,
                new PolicyChanged(parameter, newValue, version));
        applier.apply(event, clock.instant());
        publisher.publishEvent(new EventsCommitted(issued.seq()));
        log.info("policy update committed seq={} event_id={} request_id={}", issued.seq(), event.eventId(), requestId);
        return new PolicyUpdateResult(true, version);
    }
}
