package edu.inventory.desktop;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.PolicyType;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.desktop.ClusterLogic.NodeStatus;
import edu.inventory.desktop.ClusterLogic.PrimaryChoice;
import edu.inventory.desktop.ClusterLogic.PromotePlan;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * What the window does with the cluster. Every method blocks and must run off the JavaFX thread. The write path is
 * the CLI's: look the primary up, send, and on {@code UNAVAILABLE} or {@code DEADLINE_EXCEEDED} retry up to three
 * times with the same request id and a 500 ms, then 1 s backoff (docs/thiet-ke.md, section 4).
 */
final class ClusterService {
    static final int MAX_ATTEMPTS = 3;
    static final Duration FIRST_BACKOFF = Duration.ofMillis(500);

    /** Stock of one node, or the reason it could not be read. */
    record NodeInventory(String nodeId, ListInventoryReply reply, String error) { }

    record Snapshot(List<NodeStatus> statuses, Map<String, NodeInventory> inventories) { }

    /**
     * Text for the log and whether the operation succeeded. {@code alreadyExisted}: a create found the product
     * already there (made by the CLI or another window since the last refresh), which counts as success.
     */
    record Outcome(boolean ok, String message, boolean alreadyExisted) {
        Outcome(boolean ok, String message) {
            this(ok, message, false);
        }
    }

    private final Map<String, String> nodes;
    private final NodeGateway gateway;

    ClusterService(Map<String, String> nodes, NodeGateway gateway) {
        this.nodes = new LinkedHashMap<>(nodes);
        this.gateway = gateway;
    }

    /** Node id to {@code host:port}, from {@code PEER_S1..PEER_S4}; default {@code localhost:9101..9104}. */
    static Map<String, String> addressesFrom(Map<String, String> env) {
        Map<String, String> nodes = new LinkedHashMap<>();
        for (int i = 1; i <= 4; i++) {
            String value = env.get("PEER_S" + i);
            nodes.put("S" + i, value == null || value.isBlank() ? "localhost:" + (9100 + i) : value.trim());
        }
        return nodes;
    }

    Map<String, String> nodes() {
        return nodes;
    }

    // ---- reads ----------------------------------------------------------------------------------------------

    List<NodeStatus> fetchStatuses() {
        List<CompletableFuture<NodeStatus>> futures = nodes.entrySet().stream()
                .map(e -> CompletableFuture.supplyAsync(() -> status(e.getKey(), e.getValue()))).toList();
        return futures.stream().map(CompletableFuture::join).toList();
    }

    private NodeStatus status(String nodeId, String target) {
        try {
            return new NodeStatus(nodeId, target, gateway.status(target), null);
        } catch (StatusRuntimeException e) {
            return new NodeStatus(nodeId, target, null, NodeGateway.describe(e));
        }
    }

    Snapshot snapshot() {
        CompletableFuture<List<NodeStatus>> statuses = CompletableFuture.supplyAsync(this::fetchStatuses);
        Map<String, CompletableFuture<NodeInventory>> inventories = new LinkedHashMap<>();
        nodes.forEach((id, target) -> inventories.put(id, CompletableFuture.supplyAsync(() -> inventory(id, target))));
        Map<String, NodeInventory> result = new LinkedHashMap<>();
        inventories.forEach((id, future) -> result.put(id, future.join()));
        return new Snapshot(statuses.join(), result);
    }

    private NodeInventory inventory(String nodeId, String target) {
        try {
            return new NodeInventory(nodeId, gateway.listInventory(target), null);
        } catch (StatusRuntimeException e) {
            return new NodeInventory(nodeId, null, NodeGateway.describe(e));
        }
    }

    // ---- writes on the primary ------------------------------------------------------------------------------

    /** Creates the product; {@code ALREADY_EXISTS} is a success with {@link Outcome#alreadyExisted()} set. */
    Outcome createProduct(String code, String name, String unit) throws InterruptedException {
        String id = UUID.randomUUID().toString();
        CommandRequest command = CommandRequest.newBuilder().setOperation(OperationType.CREATE_PRODUCT)
                .setProductCode(code).setProductName(name).setUnit(unit).setRequestId(id).build();
        return writeToPrimary(id, target -> {
            try {
                return new Outcome(true, committed(target, gateway.execute(target, command)));
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.ALREADY_EXISTS) {
                    return new Outcome(true, "Sản phẩm " + code + " đã có trong cụm, bỏ qua bước tạo.", true);
                }
                throw e;
            }
        });
    }

    Outcome stock(boolean in, String code, long quantity) throws InterruptedException {
        return execute(CommandRequest.newBuilder().setOperation(in ? OperationType.STOCK_IN : OperationType.STOCK_OUT)
                .setProductCode(code).setQuantity(quantity));
    }

    private Outcome execute(CommandRequest.Builder request) throws InterruptedException {
        String id = UUID.randomUUID().toString();
        CommandRequest command = request.setRequestId(id).build();
        return writeToPrimary(id, target -> new Outcome(true, committed(target, gateway.execute(target, command))));
    }

    private String committed(String target, CommandReply reply) {
        return "Đã ghi trên %s: epoch=%d seq=%d%s%s".formatted(nodeIdOf(target), reply.getEpoch(), reply.getSeq(),
                reply.getVoucherNo().isEmpty() ? "" : " phiếu=" + reply.getVoucherNo(),
                reply.getMessage().isEmpty() ? "" : " (" + reply.getMessage() + ")");
    }

    Outcome setPolicy(PolicyType type, int value) throws InterruptedException {
        String id = UUID.randomUUID().toString();
        PolicyUpdateRequest request = PolicyUpdateRequest.newBuilder()
                .setPolicyType(type).setNewValue(value).setAdminRequestId(id).build();
        return writeToPrimary(id, target -> {
            PolicyUpdateReply reply = gateway.updatePolicy(target, request);
            return new Outcome(true, (reply.getAccepted() ? "Đã đổi chính sách: " : "Node không nhận: ") + type + "="
                    + value + " (configuration_version=" + reply.getConfigurationVersion() + ")"
                    + (reply.getMessage().isEmpty() ? "" : " " + reply.getMessage()));
        });
    }

    private Outcome writeToPrimary(String requestId, Function<String, Outcome> send) throws InterruptedException {
        Duration backoff = FIRST_BACKOFF;
        for (int attempt = 1; ; attempt++) {
            List<NodeStatus> statuses = fetchStatuses();
            String target;
            switch (ClusterLogic.choosePrimary(statuses)) {
                case PrimaryChoice.Found found -> target = found.primary().target();
                case PrimaryChoice.Ambiguous a -> {
                    return new Outcome(false, "Nhiều node cùng là PRIMARY ở epoch " + a.epoch() + " ("
                            + ClusterLogic.describe(a.primaries()) + "); chưa gửi gì. Đợi một node nhường rồi thử lại.");
                }
                case PrimaryChoice.NoPrimary none -> {
                    return new Outcome(false, "Không node nào trả lời là PRIMARY; chưa gửi gì. Nếu primary đã sập, dùng Promote.");
                }
            }
            try {
                return send.apply(target);
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                boolean retryable = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED;
                if (!retryable || attempt == MAX_ATTEMPTS) {
                    return new Outcome(false, ClusterLogic.commandError(e.getStatus().getCode().name(),
                            e.getStatus().getDescription())
                            + (retryable ? ". Chưa biết lệnh đã ghi hay chưa; kiểm tra tồn kho trước khi thử lại (request_id "
                            + requestId + ")." : ""));
                }
                Thread.sleep(backoff);
                backoff = backoff.multipliedBy(2);
            }
        }
    }

    private String nodeIdOf(String target) {
        return nodes.entrySet().stream().filter(e -> e.getValue().equals(target)).map(Map.Entry::getKey)
                .findFirst().orElse(target);
    }

    // ---- promote (docs/thiet-ke.md, section 6 "Promote") ----------------------------------------------------

    /** What Promote would do now, for the confirmation dialog. */
    PromotePlan planPromote() {
        return ClusterLogic.planPromote(fetchStatuses());
    }

    Outcome promote(NodeStatus candidate) {
        try {
            PromoteReply reply = gateway.promote(candidate.target(), candidate.reply().getEpoch());
            return new Outcome(true, "Đã promote %s: epoch mới=%d, start_seq=%d, nguồn S4=%s".formatted(reply.getNodeId(),
                    reply.getNewEpoch(), reply.getStartSeq(), reply.getS4SourceNodeId()));
        } catch (StatusRuntimeException e) {
            return new Outcome(false, "Promote " + candidate.nodeId() + " thất bại: " + NodeGateway.describe(e)
                    + (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED
                    ? ". Chưa biết kết quả; xem lại trạng thái cụm." : ""));
        }
    }

    /** Distinct product codes of every answering node, ascending. */
    static List<String> productCodes(Map<String, NodeInventory> inventories) {
        List<String> codes = new ArrayList<>(inventories.values().stream().filter(i -> i.reply() != null)
                .flatMap(i -> i.reply().getItemsList().stream().map(item -> item.getProductCode()))
                .distinct().sorted().toList());
        return codes;
    }

    static Optional<Long> quantity(NodeInventory inventory, String code) {
        if (inventory == null || inventory.reply() == null) {
            return Optional.empty();
        }
        return inventory.reply().getItemsList().stream().filter(i -> i.getProductCode().equals(code))
                .map(i -> i.getQuantity()).findFirst();
    }
}
