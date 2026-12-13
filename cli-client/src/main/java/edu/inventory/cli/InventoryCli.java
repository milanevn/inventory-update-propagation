package edu.inventory.cli;

import edu.inventory.cli.ClusterView.PrimaryChoice;
import edu.inventory.cli.ClusterView.PromotePlan;
import edu.inventory.cli.NodeStatusCli.TargetStatus;
import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryItem;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.OperationType;
import edu.inventory.contracts.v1.PolicyType;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;

import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Command-line client for every demo operation (docs/van-hanh.md, section 6). Run {@code --help} for the syntax.
 *
 * <p>Writes go to the primary found through {@code GetStatus} (docs/thiet-ke.md, section 4, step 1). A write
 * that fails with {@code UNAVAILABLE} or {@code DEADLINE_EXCEEDED} is retried with the same {@code request_id},
 * so a commit whose reply was lost is answered from {@code processed_requests} instead of being applied twice.
 * Deadlines follow section 5: {@code GetStatus} 3 seconds, every other RPC 5 seconds.
 */
public final class InventoryCli {
    static final int OK = 0;
    static final int FAILED = 1;
    static final int USAGE = 2;

    static final int MAX_ATTEMPTS = 3;
    static final Duration FIRST_BACKOFF = Duration.ofMillis(500);
    private static final long RPC_DEADLINE_SECONDS = 5;

    static final String USAGE_TEXT = """
            Usage: java -jar cli-client/target/cli-client.jar <command> [arguments]

            Commands:
              status [host:port ...]                          GetStatus of S1..S4 (or of the given nodes), with lag
              create <product_code> <product_name> <unit>     create a product on the primary
              stock-in <product_code> <quantity>              stock in on the primary
              stock-out <product_code> <quantity>             stock out on the primary
              inventory [<product_code>] [--node <node>]      stock of one product, or every product, on every node
                                                              (or only on <node>: S1..S4 or host:port)
              set-delay <seconds>                             delaySeconds of the S3 route (0..3600)
              set-batch <size>                                batchSize of the S4 route (1..100)
              promote                                         make the most up-to-date READY replica the primary;
                                                              refused while a serving primary answers GetStatus
              help, --help, -h                                show this text

            Options of create, stock-in, stock-out, set-delay, set-batch:
              --request-id <uuid>   reuse the request id printed by an earlier attempt; the node answers a request
                                    it already processed with the stored result (default: a new random UUID)

            Options of create, stock-in, stock-out:
              --node <node>         send to this node (S1..S4 or host:port) whatever its role, instead of the
                                    primary; a node that is not the primary refuses with FAILED_PRECONDITION (T22)

            Node addresses come from PEER_S1..PEER_S4 (default localhost:9101..9104).
            Exit code: 0 success, 1 failure, 2 invalid usage.
            """;

    /** Sleeps between retries; replaced in tests so they do not wait. */
    @FunctionalInterface
    interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private final Map<String, String> nodes;
    private final PrintStream out;
    private final PrintStream err;
    private final Sleeper sleeper;
    private final String clusterToken;

    InventoryCli(Map<String, String> nodes, PrintStream out, PrintStream err, Sleeper sleeper, String clusterToken) {
        this.nodes = new LinkedHashMap<>(nodes);
        this.out = out;
        this.err = err;
        this.sleeper = sleeper;
        this.clusterToken = clusterToken;
    }

    public static void main(String[] args) throws InterruptedException {
        InventoryCli cli = new InventoryCli(NodeAddresses.fromEnvironment(System.getenv()), System.out, System.err,
                duration -> Thread.sleep(duration), clusterToken(System.getenv()));
        System.exit(cli.run(args));
    }

    int run(String[] args) throws InterruptedException {
        Arguments arguments;
        try {
            arguments = Arguments.parse(args);
        } catch (UsageException e) {
            return usageError(e.getMessage());
        }
        try {
            return switch (arguments.command()) {
                case "help", "--help", "-h" -> {
                    out.print(USAGE_TEXT);
                    yield OK;
                }
                case "status" -> NodeStatusCli.run(
                        arguments.positional().isEmpty() ? List.copyOf(nodes.values()) : arguments.positional(), out);
                case "create" -> {
                    arguments.expect(3, "create <product_code> <product_name> <unit>");
                    List<String> p = arguments.positional();
                    yield executeCommand(arguments.requestId(), arguments.node(), CommandRequest.newBuilder()
                            .setOperation(OperationType.CREATE_PRODUCT)
                            .setProductCode(p.get(0)).setProductName(p.get(1)).setUnit(p.get(2)));
                }
                case "stock-in", "stock-out" -> {
                    arguments.expect(2, arguments.command() + " <product_code> <quantity>");
                    List<String> p = arguments.positional();
                    yield executeCommand(arguments.requestId(), arguments.node(), CommandRequest.newBuilder()
                            .setOperation("stock-in".equals(arguments.command()) ? OperationType.STOCK_IN
                                    : OperationType.STOCK_OUT)
                            .setProductCode(p.get(0)).setQuantity(parseLong(p.get(1), "quantity")));
                }
                case "inventory" -> {
                    if (arguments.positional().size() > 1) {
                        throw new UsageException("usage: inventory [<product_code>] [--node <node>]");
                    }
                    yield inventory(arguments.positional().stream().findFirst(), arguments.node());
                }
                case "set-delay" -> {
                    arguments.expect(1, "set-delay <seconds>");
                    yield updatePolicy(arguments.requestId(), PolicyType.DELAY_SECONDS,
                            parseInt(arguments.positional().get(0), "seconds"));
                }
                case "set-batch" -> {
                    arguments.expect(1, "set-batch <size>");
                    yield updatePolicy(arguments.requestId(), PolicyType.BATCH_SIZE,
                            parseInt(arguments.positional().get(0), "size"));
                }
                case "promote" -> {
                    arguments.expect(0, "promote");
                    yield promote();
                }
                default -> throw new UsageException("unknown command: " + arguments.command());
            };
        } catch (UsageException e) {
            return usageError(e.getMessage());
        }
    }

    // ---- writes on the primary ------------------------------------------------------------------------------

    private int executeCommand(Optional<String> requestId, Optional<String> node, CommandRequest.Builder request)
            throws InterruptedException {
        String id = requestId.orElseGet(() -> UUID.randomUUID().toString());
        CommandRequest command = request.setRequestId(id).build();
        Optional<String> fixedTarget = node.map(n -> NodeAddresses.resolve(nodes, n));
        return writeToPrimary(id, fixedTarget, target -> {
            CommandReply reply = call(target, channel -> InventoryServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS).executeCommand(command));
            return "committed: node=%s epoch=%d seq=%d event_id=%s%s%s".formatted(target, reply.getEpoch(),
                    reply.getSeq(), reply.getEventId(),
                    reply.getVoucherNo().isEmpty() ? "" : " voucher=" + reply.getVoucherNo(),
                    reply.getMessage().isEmpty() ? "" : " message=" + reply.getMessage());
        });
    }

    private int updatePolicy(Optional<String> requestId, PolicyType type, int value) throws InterruptedException {
        String id = requestId.orElseGet(() -> UUID.randomUUID().toString());
        PolicyUpdateRequest request = PolicyUpdateRequest.newBuilder()
                .setPolicyType(type).setNewValue(value).setAdminRequestId(id).build();
        return writeToPrimary(id, Optional.empty(), target -> {
            PolicyUpdateReply reply = call(target, channel -> NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS).updatePolicy(request));
            return "%s: %s=%d configuration_version=%d%s".formatted(reply.getAccepted() ? "accepted" : "not accepted",
                    type, value, reply.getConfigurationVersion(),
                    reply.getMessage().isEmpty() ? "" : " message=" + reply.getMessage());
        });
    }

    /**
     * Finds the primary and sends the write, up to {@link #MAX_ATTEMPTS} times with the same request id. The
     * primary is looked up again before every attempt. Two PRIMARY nodes in the same epoch stop the write (T24).
     * With {@code fixedTarget} (option {@code --node}) the write goes to that node without looking for the primary.
     */
    private int writeToPrimary(String requestId, Optional<String> fixedTarget, Function<String, String> send)
            throws InterruptedException {
        out.println("request_id=" + requestId);
        Duration backoff = FIRST_BACKOFF;
        for (int attempt = 1; ; attempt++) {
            Optional<String> chosen = fixedTarget.isPresent() ? fixedTarget : findPrimary(requestId);
            if (chosen.isEmpty()) {
                return FAILED;
            }
            String target = chosen.get();
            try {
                out.println(send.apply(target));
                return OK;
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                boolean retryable = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED;
                if (!retryable || attempt == MAX_ATTEMPTS) {
                    err.println("error: " + describe(e) + (retryable
                            ? "; the outcome is unknown, retry later with --request-id " + requestId
                            : ""));
                    return FAILED;
                }
                err.println("attempt " + attempt + " failed: " + describe(e) + "; retrying in "
                        + backoff.toMillis() + " ms with the same request_id");
                sleeper.sleep(backoff);
                backoff = backoff.multipliedBy(2);
            }
        }
    }

    /** The primary's address, or empty after printing why no write is sent. */
    private Optional<String> findPrimary(String requestId) throws InterruptedException {
        List<TargetStatus> statuses = NodeStatusCli.fetchAll(List.copyOf(nodes.values()));
        switch (ClusterView.choosePrimary(statuses)) {
            case PrimaryChoice.Found found -> {
                return Optional.of(found.primary().target());
            }
            case PrimaryChoice.Ambiguous a -> {
                err.println("error: several nodes are PRIMARY in epoch " + a.epoch() + ": "
                        + ClusterView.describe(a.primaries()) + "; nothing was sent. Wait until one steps down"
                        + " (check with: status), then retry with --request-id " + requestId);
                return Optional.empty();
            }
            case PrimaryChoice.NoPrimary none -> {
                err.println("error: no node answered GetStatus as PRIMARY; nothing was sent."
                        + " If the primary is down, run: promote");
                printUnanswered(statuses);
                return Optional.empty();
            }
        }
    }

    // ---- reads ----------------------------------------------------------------------------------------------

    private int inventory(Optional<String> productCode, Optional<String> node) throws InterruptedException {
        List<String> targets = node.map(n -> List.of(NodeAddresses.resolve(nodes, n)))
                .orElseGet(() -> List.copyOf(nodes.values()));
        List<Answer> answers = inParallel(targets, target -> {
            try {
                return new Answer(true, productCode.isPresent()
                        ? formatItem(target, getInventory(target, productCode.get()))
                        : formatList(target, listInventory(target)));
            } catch (StatusRuntimeException e) {
                return new Answer(false, target + " -> " + describe(e));
            }
        });
        answers.forEach(answer -> out.println(answer.text()));
        return answers.stream().allMatch(Answer::ok) ? OK : FAILED;
    }

    private record Answer(boolean ok, String text) { }

    private InventoryReply getInventory(String target, String productCode) {
        return call(target, channel -> InventoryServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .getInventory(InventoryQuery.newBuilder().setProductCode(productCode).build()));
    }

    private ListInventoryReply listInventory(String target) {
        return call(target, channel -> InventoryServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                .listInventory(ListInventoryRequest.getDefaultInstance()));
    }

    static String formatItem(String target, InventoryReply reply) {
        return "%s -> node=%s epoch=%d applied=%d product=%s quantity=%d unit=%s name=%s".formatted(target,
                reply.getNodeId(), reply.getEpoch(), reply.getLastAppliedSeq(), reply.getProductCode(),
                reply.getQuantity(), reply.getUnit(), reply.getProductName());
    }

    static String formatList(String target, ListInventoryReply reply) {
        StringBuilder text = new StringBuilder("%s -> node=%s epoch=%d applied=%d products=%d".formatted(target,
                reply.getNodeId(), reply.getEpoch(), reply.getLastAppliedSeq(), reply.getItemsCount()));
        for (InventoryItem item : reply.getItemsList()) {
            text.append(System.lineSeparator()).append("  %s quantity=%d unit=%s name=%s".formatted(
                    item.getProductCode(), item.getQuantity(), item.getUnit(), item.getProductName()));
        }
        return text.toString();
    }

    // ---- promote (docs/thiet-ke.md, section 6 "Promote": the CLI does steps 1, 2 and 5) ----------------------

    private int promote() throws InterruptedException {
        List<TargetStatus> before = NodeStatusCli.fetchAll(List.copyOf(nodes.values()));
        Optional<NodeStatusReply> primaryBefore = NodeStatusCli.selectPrimary(before);
        for (TargetStatus status : before) {
            out.println(NodeStatusCli.formatLine(status, primaryBefore));
        }
        TargetStatus candidate;
        switch (ClusterView.planPromote(before)) {
            case PromotePlan.Refused refused -> {
                err.println("promote refused: " + refused.reason());
                return FAILED;
            }
            case PromotePlan.Candidate c -> {
                candidate = c.node();
                out.println("candidate: " + ClusterView.id(candidate) + " (" + c.reason() + ")");
            }
        }
        long expectedEpoch = candidate.reply().getEpoch();
        PromoteReply reply;
        try {
            reply = call(candidate.target(), channel -> NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                    .promote(PromoteRequest.newBuilder().setExpectedEpoch(expectedEpoch).build()));
        } catch (StatusRuntimeException e) {
            err.println("error: promote of " + ClusterView.id(candidate) + " failed: " + describe(e)
                    + (e.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED
                    ? "; the outcome is unknown, check with: status" : ""));
            return FAILED;
        }
        out.println("promoted: node=%s new_epoch=%d start_seq=%d s4_source=%s".formatted(reply.getNodeId(),
                reply.getNewEpoch(), reply.getStartSeq(), reply.getS4SourceNodeId()));
        List<TargetStatus> after = NodeStatusCli.fetchAll(List.copyOf(nodes.values()));
        Optional<NodeStatusReply> primary = NodeStatusCli.selectPrimary(after);
        for (TargetStatus status : after) {
            out.println(NodeStatusCli.formatLine(status, primary));
        }
        return OK;
    }

    // ---- helpers --------------------------------------------------------------------------------------------

    private void printUnanswered(List<TargetStatus> statuses) {
        statuses.stream().filter(s -> !s.isSuccess())
                .forEach(s -> err.println("  " + s.target() + " -> " + s.error()));
    }

    private int usageError(String message) {
        err.println("error: " + message);
        err.println("Run with --help to list the commands.");
        return USAGE;
    }

    static String describe(StatusRuntimeException e) {
        Status status = e.getStatus();
        return status.getCode() + (status.getDescription() == null ? "" : " " + status.getDescription());
    }

    /** Default of {@code CLUSTER_TOKEN}, the same as the node's: for the local cluster only. */
    static final String LOCAL_CLUSTER_TOKEN = "local_only_change_me";

    /** Token sent as {@code authorization: Bearer <token>}: {@code CLUSTER_TOKEN}, else the local default. */
    static String clusterToken(Map<String, String> environment) {
        String token = environment.get("CLUSTER_TOKEN");
        return token == null || token.isBlank() ? LOCAL_CLUSTER_TOKEN : token;
    }

    /**
     * Header added to every call; promote, set-delay and set-batch need it (docs/thiet-ke.md, section 5).
     * A token outside printable ASCII cannot travel in a gRPC header: the call fails with
     * {@code INVALID_ARGUMENT} instead of the CLI failing before any command runs.
     */
    static Metadata authorization(String token) {
        if (!token.chars().allMatch(c -> c >= 0x20 && c <= 0x7E)) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("CLUSTER_TOKEN must contain printable ASCII characters only")
                    .asRuntimeException();
        }
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        return headers;
    }

    /** One channel per call: the CLI makes a handful of calls per run. Plaintext: trusted LAN only. */
    private <T> T call(String target, Function<ManagedChannel, T> rpc) {
        Metadata authorization = authorization(clusterToken);
        ManagedChannel channel;
        try {
            channel = ManagedChannelBuilder.forTarget(target).usePlaintext()
                    .intercept(MetadataUtils.newAttachHeadersInterceptor(authorization)).build();
        } catch (IllegalArgumentException e) {
            throw Status.INVALID_ARGUMENT.withDescription("bad address " + target + ": " + e.getMessage())
                    .asRuntimeException();
        }
        try {
            return rpc.apply(channel);
        } finally {
            channel.shutdownNow();
        }
    }

    private static List<Answer> inParallel(List<String> targets, Function<String, Answer> task)
            throws InterruptedException {
        List<Future<Answer>> futures = new ArrayList<>(targets.size());
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String target : targets) {
                futures.add(executor.submit(() -> task.apply(target)));
            }
            List<Answer> answers = new ArrayList<>(targets.size());
            for (int i = 0; i < targets.size(); i++) {
                try {
                    answers.add(futures.get(i).get());
                } catch (ExecutionException e) {
                    answers.add(new Answer(false, targets.get(i) + " -> " + e.getCause()));
                }
            }
            return answers;
        }
    }

    private static long parseLong(String value, String name) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new UsageException(name + " must be an integer: " + value);
        }
    }

    private static int parseInt(String value, String name) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new UsageException(name + " must be an integer: " + value);
        }
    }

    static final class UsageException extends RuntimeException {
        UsageException(String message) {
            super(message);
        }
    }

    /** {@code <command> [positional ...] [--request-id <uuid>] [--node <node>]}. */
    record Arguments(String command, List<String> positional, Optional<String> requestId, Optional<String> node) {

        static Arguments parse(String[] args) {
            if (args.length == 0) {
                throw new UsageException("missing command");
            }
            String command = args[0];
            List<String> positional = new ArrayList<>();
            String requestId = null;
            String node = null;
            for (int i = 1; i < args.length; i++) {
                switch (args[i]) {
                    case "--request-id" -> requestId = value(args, ++i, "--request-id");
                    case "--node" -> node = value(args, ++i, "--node");
                    default -> {
                        if (args[i].startsWith("--")) {
                            throw new UsageException("unknown option: " + args[i]);
                        }
                        positional.add(args[i]);
                    }
                }
            }
            if (requestId != null && !List.of("create", "stock-in", "stock-out", "set-delay", "set-batch")
                    .contains(command)) {
                throw new UsageException("--request-id is not an option of " + command);
            }
            if (node != null && !List.of("inventory", "create", "stock-in", "stock-out").contains(command)) {
                throw new UsageException("--node is not an option of " + command);
            }
            return new Arguments(command, List.copyOf(positional), Optional.ofNullable(requestId),
                    Optional.ofNullable(node));
        }

        private static String value(String[] args, int index, String option) {
            if (index >= args.length) {
                throw new UsageException(option + " needs a value");
            }
            return args[index];
        }

        void expect(int count, String syntax) {
            if (positional.size() != count) {
                throw new UsageException("usage: " + syntax);
            }
        }
    }
}
