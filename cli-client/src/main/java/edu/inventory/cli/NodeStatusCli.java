package edu.inventory.cli;

import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * The {@code status} command: {@code GetStatus} of each target, with the lag behind the current primary.
 * Exit code 0 only if every target answered.
 */
final class NodeStatusCli {
    private NodeStatusCli() { }

    static int run(List<String> targets, PrintStream out) throws InterruptedException {
        List<TargetStatus> statuses = fetchAll(targets);
        Optional<NodeStatusReply> primary = selectPrimary(statuses);
        for (TargetStatus status : statuses) {
            out.println(formatLine(status, primary));
        }
        if (ClusterView.choosePrimary(statuses) instanceof ClusterView.PrimaryChoice.Ambiguous a) {
            out.println("WARNING: several nodes are PRIMARY in epoch " + a.epoch() + ": "
                    + ClusterView.describe(a.primaries()) + "; writes are refused until one steps down");
        }
        return statuses.stream().allMatch(TargetStatus::isSuccess) ? 0 : 1;
    }

    /** GetStatus of every target in parallel, in the order given. */
    static List<TargetStatus> fetchAll(List<String> targets) throws InterruptedException {
        List<Future<TargetStatus>> futures = new ArrayList<>(targets.size());
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String target : targets) {
                futures.add(executor.submit(() -> fetchStatus(target)));
            }
            List<TargetStatus> statuses = new ArrayList<>(targets.size());
            for (int i = 0; i < targets.size(); i++) {
                try {
                    statuses.add(futures.get(i).get());
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause() == null ? e : e.getCause();
                    statuses.add(TargetStatus.failure(targets.get(i), cause.toString()));
                }
            }
            return statuses;
        }
    }

    /**
     * The primary the lag is measured against: the same node writes are sent to ({@link ClusterView#choosePrimary}).
     * None when no node answered as PRIMARY, or when several are PRIMARY in the highest epoch (lag is then n/a).
     */
    static Optional<NodeStatusReply> selectPrimary(List<TargetStatus> statuses) {
        return ClusterView.choosePrimary(statuses) instanceof ClusterView.PrimaryChoice.Found found
                ? Optional.of(found.primary().reply())
                : Optional.empty();
    }

    static String formatLine(TargetStatus status, Optional<NodeStatusReply> primary) {
        if (!status.isSuccess()) {
            return "%s -> %s".formatted(status.target(), status.error());
        }
        NodeStatusReply reply = status.reply();
        String role = reply.getRole().isEmpty() ? "UNASSIGNED" : reply.getRole();
        String lag = computeLag(reply, primary);
        return "%s -> node=%s role=%s epoch=%d issued=%d applied=%d lag=%s status=%s".formatted(
                status.target(), reply.getNodeId(), role, reply.getEpoch(),
                reply.getLastIssuedSeq(), reply.getLastAppliedSeq(), lag, reply.getStatus());
    }

    static String computeLag(NodeStatusReply reply, Optional<NodeStatusReply> primary) {
        if (primary.isEmpty()) {
            return "n/a";
        }
        NodeStatusReply selected = primary.get();
        if ("PRIMARY".equals(reply.getRole())
                && (reply.getEpoch() != selected.getEpoch()
                || !reply.getNodeId().equals(selected.getNodeId()))) {
            return "stale";
        }
        if (reply.getEpoch() < selected.getEpoch() && reply.getLastAppliedSeq() > selected.getLastIssuedSeq()) {
            return "stale";
        }
        return Long.toString(Math.max(0L, selected.getLastIssuedSeq() - reply.getLastAppliedSeq()));
    }

    static TargetStatus fetchStatus(String target) throws InterruptedException {
        ManagedChannel channel = null;
        try {
            channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build(); // local LAN only
            NodeStatusReply reply = NodeServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getStatus(NodeStatusRequest.getDefaultInstance());
            return TargetStatus.success(target, reply);
        } catch (StatusRuntimeException e) {
            String desc = e.getStatus().getDescription() == null ? "" : " " + e.getStatus().getDescription();
            return TargetStatus.failure(target, e.getStatus().getCode() + desc);
        } catch (IllegalArgumentException e) {
            return TargetStatus.failure(target, "INVALID_ARGUMENT " + e.getMessage());
        } finally {
            if (channel != null) {
                channel.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
    }

    record TargetStatus(String target, NodeStatusReply reply, String error) {
        static TargetStatus success(String target, NodeStatusReply reply) {
            return new TargetStatus(target, Objects.requireNonNull(reply), null);
        }

        static TargetStatus failure(String target, String error) {
            return new TargetStatus(target, null, Objects.requireNonNull(error));
        }

        boolean isSuccess() {
            return reply != null;
        }
    }
}
