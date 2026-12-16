package edu.inventory.desktop;

import edu.inventory.contracts.v1.NodeStatusReply;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Decisions taken from the {@code GetStatus} answers: where to send a write (docs/thiet-ke.md, section 4, step 1)
 * and which node to promote (section 6 "Promote"). Pure functions, no I/O. The rules are the CLI's.
 */
final class ClusterLogic {
    /** Tie order of promote candidates with the same (epoch, last_applied_seq). */
    private static final List<String> PROMOTE_PRIORITY = List.of("S2", "S3", "S4", "S1");

    private ClusterLogic() { }

    /** Answer of one node to {@code GetStatus}: a reply, or the reason there is none. */
    record NodeStatus(String nodeId, String target, NodeStatusReply reply, String error) {
        boolean ok() {
            return reply != null;
        }

        String role() {
            return ok() ? reply.getRole() : "";
        }
    }

    sealed interface PrimaryChoice {
        record Found(NodeStatus primary) implements PrimaryChoice { }

        record NoPrimary() implements PrimaryChoice { }

        /** Two or more nodes claim PRIMARY in the same, highest epoch: never write (T24). */
        record Ambiguous(long epoch, List<NodeStatus> primaries) implements PrimaryChoice { }
    }

    /** The PRIMARY with the highest epoch; an older PRIMARY that has not stepped down yet is ignored. */
    static PrimaryChoice choosePrimary(List<NodeStatus> statuses) {
        List<NodeStatus> primaries = statuses.stream().filter(NodeStatus::ok)
                .filter(s -> "PRIMARY".equals(s.reply().getRole())).toList();
        if (primaries.isEmpty()) {
            return new PrimaryChoice.NoPrimary();
        }
        long epoch = primaries.stream().mapToLong(s -> s.reply().getEpoch()).max().orElseThrow();
        List<NodeStatus> top = primaries.stream().filter(s -> s.reply().getEpoch() == epoch).toList();
        return top.size() == 1 ? new PrimaryChoice.Found(top.get(0)) : new PrimaryChoice.Ambiguous(epoch, top);
    }

    static Optional<NodeStatus> primaryOf(List<NodeStatus> statuses) {
        return choosePrimary(statuses) instanceof PrimaryChoice.Found f ? Optional.of(f.primary()) : Optional.empty();
    }

    /** How many events the node is behind the primary; empty when either side did not answer. */
    static Optional<Long> lag(NodeStatus node, Optional<NodeStatus> primary) {
        if (!node.ok() || primary.isEmpty() || node == primary.get()) {
            return Optional.empty();
        }
        return Optional.of(Math.max(0, primary.get().reply().getLastIssuedSeq() - node.reply().getLastAppliedSeq()));
    }

    sealed interface PromotePlan {
        /** A serving primary (PRIMARY, READY, highest epoch) still answers: promoting now would create a second one. */
        record Refused(String reason) implements PromotePlan { }

        record Candidate(NodeStatus node, String reason) implements PromotePlan { }
    }

    static PromotePlan planPromote(List<NodeStatus> statuses) {
        long highestEpoch = statuses.stream().filter(NodeStatus::ok).mapToLong(s -> s.reply().getEpoch()).max().orElse(0);
        List<NodeStatus> serving = statuses.stream().filter(NodeStatus::ok)
                .filter(s -> "PRIMARY".equals(s.reply().getRole()) && "READY".equals(s.reply().getStatus()))
                .filter(s -> s.reply().getEpoch() >= highestEpoch).toList();
        if (!serving.isEmpty()) {
            return new PromotePlan.Refused("Primary vẫn đang phục vụ (" + describe(serving)
                    + "). Chỉ promote khi primary đã sập hoặc không còn READY.");
        }
        List<NodeStatus> ready = statuses.stream().filter(NodeStatus::ok)
                .filter(s -> "READY".equals(s.reply().getStatus()) && "REPLICA".equals(s.reply().getRole()))
                .sorted(PROMOTE_ORDER).toList();
        if (ready.isEmpty()) {
            return new PromotePlan.Refused("Không có replica READY nào trả lời; không có node để promote.");
        }
        NodeStatus best = ready.get(0);
        StringBuilder reason = new StringBuilder("Node có (epoch, last_applied_seq) cao nhất trong các replica READY: ")
                .append(describe(ready));
        List<NodeStatus> leftOut = statuses.stream().filter(NodeStatus::ok).filter(s -> !ready.contains(s))
                .filter(s -> s.reply().getEpoch() > best.reply().getEpoch()
                        || (s.reply().getEpoch() == best.reply().getEpoch()
                        && s.reply().getLastAppliedSeq() > best.reply().getLastAppliedSeq()))
                .toList();
        if (!leftOut.isEmpty()) {
            reason.append(". CẢNH BÁO: các sự kiện của node sau chưa được nhân bản và sẽ bị bỏ lại: ")
                    .append(describe(leftOut));
        }
        return new PromotePlan.Candidate(best, reason.toString());
    }

    private static final Comparator<NodeStatus> PROMOTE_ORDER = Comparator
            .comparingLong((NodeStatus s) -> s.reply().getEpoch()).reversed()
            .thenComparing(Comparator.comparingLong((NodeStatus s) -> s.reply().getLastAppliedSeq()).reversed())
            .thenComparingInt(s -> {
                int index = PROMOTE_PRIORITY.indexOf(s.reply().getNodeId());
                return index < 0 ? PROMOTE_PRIORITY.size() : index;
            });

    static String describe(List<NodeStatus> nodes) {
        return nodes.stream()
                .map(s -> "%s(epoch=%d, applied=%d)".formatted(s.reply().getNodeId(), s.reply().getEpoch(),
                        s.reply().getLastAppliedSeq()))
                .collect(Collectors.joining(", "));
    }
}
