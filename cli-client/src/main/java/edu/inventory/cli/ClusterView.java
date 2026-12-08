package edu.inventory.cli;

import edu.inventory.cli.NodeStatusCli.TargetStatus;
import edu.inventory.contracts.v1.NodeStatusReply;

import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Decisions taken from the {@code GetStatus} answers of the cluster: where to send a write (docs/thiet-ke.md,
 * section 4, step 1) and which node to promote (section 6 "Promote", steps 1 and 2). Pure functions, no I/O.
 */
final class ClusterView {
    /** Tie order of promote candidates with the same (epoch, last_applied_seq): S2, then S3, then S4. */
    private static final List<String> PROMOTE_PRIORITY = List.of("S2", "S3", "S4", "S1");

    private ClusterView() { }

    sealed interface PrimaryChoice {
        record Found(TargetStatus primary) implements PrimaryChoice { }

        record NoPrimary() implements PrimaryChoice { }

        /** Two or more nodes claim PRIMARY in the same, highest epoch: never write (T24). */
        record Ambiguous(long epoch, List<TargetStatus> primaries) implements PrimaryChoice { }
    }

    /** The PRIMARY with the highest epoch; an older PRIMARY that has not stepped down yet is ignored. */
    static PrimaryChoice choosePrimary(List<TargetStatus> statuses) {
        List<TargetStatus> primaries = statuses.stream()
                .filter(TargetStatus::isSuccess)
                .filter(s -> "PRIMARY".equals(s.reply().getRole()))
                .toList();
        if (primaries.isEmpty()) {
            return new PrimaryChoice.NoPrimary();
        }
        long epoch = primaries.stream().mapToLong(s -> s.reply().getEpoch()).max().orElseThrow();
        List<TargetStatus> top = primaries.stream().filter(s -> s.reply().getEpoch() == epoch).toList();
        return top.size() == 1 ? new PrimaryChoice.Found(top.get(0)) : new PrimaryChoice.Ambiguous(epoch, top);
    }

    sealed interface PromotePlan {
        /** A serving primary (PRIMARY, READY, highest epoch) still answers: promoting now would create a second one. */
        record Refused(String reason) implements PromotePlan { }

        record Candidate(TargetStatus node, String reason) implements PromotePlan { }
    }

    static PromotePlan planPromote(List<TargetStatus> statuses) {
        long highestEpoch = statuses.stream().filter(TargetStatus::isSuccess)
                .mapToLong(s -> s.reply().getEpoch()).max().orElse(0);
        List<TargetStatus> serving = statuses.stream()
                .filter(TargetStatus::isSuccess)
                .filter(s -> "PRIMARY".equals(s.reply().getRole()) && "READY".equals(s.reply().getStatus()))
                .filter(s -> s.reply().getEpoch() >= highestEpoch)
                .toList();
        if (!serving.isEmpty()) {
            return new PromotePlan.Refused("a serving primary answers GetStatus: " + describe(serving)
                    + "; promote only after the primary is down or no longer READY");
        }
        // Only a READY REPLICA accepts Promote; an old PRIMARY that is not serving (decision 20) is not eligible.
        List<TargetStatus> ready = statuses.stream()
                .filter(TargetStatus::isSuccess)
                .filter(s -> "READY".equals(s.reply().getStatus()) && "REPLICA".equals(s.reply().getRole()))
                .sorted(PROMOTE_ORDER)
                .toList();
        if (ready.isEmpty()) {
            return new PromotePlan.Refused("no READY REPLICA answered GetStatus; nothing to promote");
        }
        TargetStatus best = ready.get(0);
        StringBuilder reason = new StringBuilder("highest (epoch, last_applied_seq) among READY REPLICA nodes: ")
                .append(describe(ready));
        if (ready.size() > 1 && PROMOTE_ORDER.compare(best, ready.get(1)) != 0
                && sameProgress(best.reply(), ready.get(1).reply())) {
            reason.append("; tie broken by order S2, S3, S4");
        }
        List<TargetStatus> excluded = statuses.stream().filter(s -> !ready.contains(s)).toList();
        if (!excluded.isEmpty()) {
            reason.append("; not eligible: ").append(excluded.stream()
                    .map(s -> s.isSuccess() ? id(s) + " " + s.reply().getRole() + " " + s.reply().getStatus()
                            : s.target() + " no answer")
                    .collect(Collectors.joining(", ")));
        }
        List<TargetStatus> leftOut = statuses.stream().filter(TargetStatus::isSuccess)
                .filter(s -> !ready.contains(s))
                .filter(s -> isAhead(s.reply(), best.reply()))
                .toList();
        if (!leftOut.isEmpty()) {
            reason.append("; WARNING events of these nodes are not replicated and will be left out: ")
                    .append(describe(leftOut));
        }
        return new PromotePlan.Candidate(best, reason.toString());
    }

    private static final Comparator<TargetStatus> PROMOTE_ORDER = Comparator
            .comparingLong((TargetStatus s) -> s.reply().getEpoch()).reversed()
            .thenComparing(Comparator.comparingLong((TargetStatus s) -> s.reply().getLastAppliedSeq()).reversed())
            .thenComparingInt(s -> priority(s.reply().getNodeId()));

    private static int priority(String nodeId) {
        int index = PROMOTE_PRIORITY.indexOf(nodeId);
        return index < 0 ? PROMOTE_PRIORITY.size() : index;
    }

    /** Strictly ahead by (epoch, last_applied_seq); the node-priority tie-break does not count as "ahead". */
    private static boolean isAhead(NodeStatusReply node, NodeStatusReply candidate) {
        return node.getEpoch() > candidate.getEpoch()
                || (node.getEpoch() == candidate.getEpoch() && node.getLastAppliedSeq() > candidate.getLastAppliedSeq());
    }

    private static boolean sameProgress(NodeStatusReply a, NodeStatusReply b) {
        return a.getEpoch() == b.getEpoch() && a.getLastAppliedSeq() == b.getLastAppliedSeq();
    }

    static String describe(List<TargetStatus> nodes) {
        return nodes.stream()
                .map(s -> "%s(epoch=%d, applied=%d)".formatted(id(s), s.reply().getEpoch(), s.reply().getLastAppliedSeq()))
                .collect(Collectors.joining(", "));
    }

    static String id(TargetStatus status) {
        return status.reply().getNodeId() + " " + status.target();
    }
}
