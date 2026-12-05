package edu.inventory.node.inventory;

import edu.inventory.domain.EventEnvelope;
import edu.inventory.domain.EventType;
import edu.inventory.node.core.CommandResult;
import edu.inventory.node.core.EventApplier;
import edu.inventory.node.core.EventCodec;
import edu.inventory.node.core.EventPayload;
import edu.inventory.node.core.EventsCommitted;
import edu.inventory.node.core.IssuedSeq;
import edu.inventory.node.core.NodeState;
import edu.inventory.node.core.NodeStateRepository;
import edu.inventory.node.core.NodeUnavailableException;
import edu.inventory.node.core.NotPrimaryException;
import edu.inventory.node.core.RejectionCode;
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
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Write path on the primary, in one transaction (docs/thiet-ke.md, section 4 "Ghi tại primary"). Step 1, the
 * format check, is {@link Command#parse}; this service runs steps 2–6:
 * <ol start="2">
 *   <li>lock {@code node_state}; reject while the startup check runs ({@link StartupGate}), then unless it is
 *       {@code READY}, then unless it is the primary;</li>
 *   <li>answer a retried {@code request_id} from {@code processed_requests};</li>
 *   <li>check the command against the data; a rejected command only stores its result and commits;</li>
 *   <li>issue the next {@code seq} under the same lock;</li>
 *   <li>apply the event with {@link EventApplier} and signal {@link EventsCommitted} for after the commit.</li>
 * </ol>
 * Rejections are returned, not thrown: an exception rolls the transaction back and would lose the stored
 * result. Exceptions ({@link NotPrimaryException}, {@link NodeUnavailableException},
 * {@link InvalidRequestException}) leave no row at all.
 */
@Service
public class InventoryCommandService {
    private static final Logger log = LoggerFactory.getLogger(InventoryCommandService.class);

    private final NodeStateRepository nodeState;
    private final ProcessedRequestRepository processedRequests;
    private final InventoryRepository repository;
    private final EventApplier applier;
    private final EventCodec codec;
    private final Clock clock;
    private final ApplicationEventPublisher publisher;
    private final StartupGate startupGate;

    public InventoryCommandService(NodeStateRepository nodeState, ProcessedRequestRepository processedRequests,
                                   InventoryRepository repository, EventApplier applier, EventCodec codec, Clock clock,
                                   ApplicationEventPublisher publisher, StartupGate startupGate) {
        this.nodeState = nodeState;
        this.processedRequests = processedRequests;
        this.repository = repository;
        this.applier = applier;
        this.codec = codec;
        this.clock = clock;
        this.publisher = publisher;
        this.startupGate = startupGate;
    }

    @Transactional
    public CommandResult execute(Command command) {
        NodeState state = nodeState.lockForWrite();
        // Checked under the lock, so a write never runs while the startup check is still deciding the role.
        startupGate.requireOpen();
        // Status before role: a QUARANTINED or RESTORING node answers UNAVAILABLE to every RPC but GetStatus,
        // whatever its role (design section 5).
        NodeUnavailableException.requireReady(state.status());
        if (!"PRIMARY".equals(state.role())) throw new NotPrimaryException("node is not the primary: " + state.role());

        String requestPayload = requestPayload(command);
        Optional<StoredRequest> stored = processedRequests.find(command.requestId(), requestPayload);
        if (stored.isPresent()) {
            if (!stored.get().sameRequest())
                throw new InvalidRequestException("request_id " + command.requestId() + " was used for a different request");
            log.info("retried request_id={} answered from processed_requests", command.requestId());
            return codec.commandResult(stored.get().responsePayload());
        }

        Optional<CommandResult.Rejected> rejected = check(command);
        if (rejected.isPresent()) {
            processedRequests.insertRejected(command.requestId(), requestPayload,
                    codec.rejectedResponsePayload(rejected.get().code(), rejected.get().message()));
            log.info("rejected request_id={} {}: {}", command.requestId(), rejected.get().code(), rejected.get().message());
            return rejected.get();
        }

        IssuedSeq issued = nodeState.issueNextSeq();
        EventEnvelope event = codec.envelope(UUID.randomUUID(), issued.epoch(), issued.seq(), command.requestId(),
                payload(command, issued));
        applier.apply(event, clock.instant());
        publisher.publishEvent(new EventsCommitted(issued.seq()));
        log.info("committed seq={} event_id={} type={} epoch={} request_id={}",
                event.seq(), event.eventId(), event.type(), event.epoch(), event.requestId());
        return codec.commandResult(codec.responsePayload(event));
    }

    /** Step 4: checks against the data, under the lock, so the event is known to apply. */
    private Optional<CommandResult.Rejected> check(Command command) {
        OptionalLong quantity = repository.findQuantity(command.productCode());
        return switch (command) {
            case Command.CreateProduct c -> quantity.isPresent()
                    ? reject(RejectionCode.ALREADY_EXISTS, "Product already exists: " + c.productCode())
                    : Optional.empty();
            case Command.StockIn c -> {
                if (quantity.isEmpty()) yield reject(RejectionCode.NOT_FOUND, "Product not found: " + c.productCode());
                // inventory.quantity is BIGINT; checking here keeps the event applicable (design section 4, step 4).
                if (Long.MAX_VALUE - quantity.getAsLong() < c.quantity())
                    yield reject(RejectionCode.FAILED_PRECONDITION, "Stock of " + c.productCode()
                            + " would exceed the maximum " + Long.MAX_VALUE + ": have " + quantity.getAsLong()
                            + ", requested " + c.quantity());
                yield Optional.empty();
            }
            case Command.StockOut c -> {
                if (quantity.isEmpty()) yield reject(RejectionCode.NOT_FOUND, "Product not found: " + c.productCode());
                if (quantity.getAsLong() < c.quantity())
                    yield reject(RejectionCode.FAILED_PRECONDITION, "Not enough stock for " + c.productCode()
                            + ": have " + quantity.getAsLong() + ", requested " + c.quantity());
                yield Optional.empty();
            }
        };
    }

    private static Optional<CommandResult.Rejected> reject(RejectionCode code, String message) {
        return Optional.of(new CommandResult.Rejected(code, message));
    }

    private String requestPayload(Command command) {
        return switch (command) {
            case Command.CreateProduct c -> codec.commandRequestPayload(EventType.CREATE_PRODUCT, c.productCode(),
                    c.productName(), c.unit(), 0);
            case Command.StockIn c -> codec.commandRequestPayload(EventType.STOCK_IN, c.productCode(), null, null,
                    c.quantity());
            case Command.StockOut c -> codec.commandRequestPayload(EventType.STOCK_OUT, c.productCode(), null, null,
                    c.quantity());
        };
    }

    /** Voucher numbers use the epoch and seq issued under the lock ({@link IssuedSeq}). */
    private static EventPayload payload(Command command, IssuedSeq issued) {
        return switch (command) {
            case Command.CreateProduct c -> new EventPayload.ProductCreated(c.productCode(), c.productName(), c.unit());
            case Command.StockIn c -> new EventPayload.StockIn(c.productCode(), c.quantity(),
                    EventCodec.voucherNo(EventType.STOCK_IN, issued.epoch(), issued.seq()));
            case Command.StockOut c -> new EventPayload.StockOut(c.productCode(), c.quantity(),
                    EventCodec.voucherNo(EventType.STOCK_OUT, issued.epoch(), issued.seq()));
        };
    }
}
