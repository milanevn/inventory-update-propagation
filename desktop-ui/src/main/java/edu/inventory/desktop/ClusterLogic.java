package edu.inventory.desktop;

import edu.inventory.contracts.v1.NodeStatusReply;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
        StringBuilder reason = new StringBuilder(best.reply().getNodeId()
                + " có dữ liệu mới nhất trong các replica READY (epoch rồi seq cao nhất): ").append(describe(ready));
        List<NodeStatus> leftOut = statuses.stream().filter(NodeStatus::ok).filter(s -> !ready.contains(s))
                .filter(s -> s.reply().getEpoch() > best.reply().getEpoch()
                        || (s.reply().getEpoch() == best.reply().getEpoch()
                        && s.reply().getLastAppliedSeq() > best.reply().getLastAppliedSeq()))
                .toList();
        if (!leftOut.isEmpty()) {
            reason.append(".\n\nCẢNH BÁO: các sự kiện của node sau chưa được nhân bản và sẽ bị bỏ lại: ")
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

    /**
     * The node that feeds S4, as far as the window can know it (thiet-ke.md section 4): S2 in epoch 1, and S2 when S2
     * is the primary (a promoted S2 is alive, so it is S4's source). Fixed for the epoch: it does not change when S2
     * is down, S4 waits. Any other case is decided at promote time and not reported by GetStatus: "" (unknown).
     * No primary, or S4 the primary: "".
     */
    static String s4Source(String primary, boolean firstEpoch) {
        if (primary == null || primary.isEmpty() || primary.equals("S4")) {
            return "";
        }
        return firstEpoch || primary.equals("S2") ? "S2" : "";
    }

    /** The server's stock-out refusal (InventoryCommandService); other errors are shown as the server sent them. */
    private static final Pattern NOT_ENOUGH_STOCK =
            Pattern.compile("Not enough stock for (\\S+): have (\\d+), requested (\\d+)");

    /**
     * Text for a refused command: a stock-out above the stock gets a plain sentence; anything else stays
     * "CODE description" so no detail is lost when the server's wording changes.
     */
    static String commandError(String code, String description) {
        Matcher m = description == null ? null : NOT_ENOUGH_STOCK.matcher(description);
        if (m != null && m.find()) {
            return "Không đủ tồn: " + m.group(1) + " còn " + m.group(2) + ", yêu cầu xuất " + m.group(3)
                    + ". Không ghi gì.";
        }
        return "Lỗi: " + code + (description == null ? "" : " " + description);
    }

    /** Where a node card sits in the flow: column 0 (primary), 2 or 4, and its row. */
    record Cell(int column, int row) { }

    /**
     * Places the cards so that each arrow starts at the card on its left: the primary in column 0, the nodes it
     * feeds in column 2, a node fed by a column-2 node (S4 from S2) next to it in column 4, and nodes with no
     * incoming stream in the free rows of column 4. {@code sources} maps a node to the node that feeds it.
     * Without a primary the cards keep the design's layout: S1 | S2, S3 | S4.
     */
    static Map<String, Cell> cardLayout(List<String> nodes, String primary, Map<String, String> sources) {
        Map<String, Cell> cells = new java.util.LinkedHashMap<>();
        if (primary == null || primary.isEmpty() || !nodes.contains(primary)) {
            cells.put("S1", new Cell(0, 0));
            cells.put("S2", new Cell(2, 0));
            cells.put("S3", new Cell(2, 1));
            cells.put("S4", new Cell(4, 0));
            return cells;
        }
        cells.put(primary, new Cell(0, 0));
        int middle = 0;
        for (String node : nodes) {
            if (!node.equals(primary) && primary.equals(sources.get(node))) {
                cells.put(node, new Cell(2, middle++));
            }
        }
        java.util.Set<Integer> rightRows = new java.util.HashSet<>();
        for (String node : nodes) {
            Cell source = cells.get(sources.get(node));
            if (!cells.containsKey(node) && source != null && source.column() == 2 && rightRows.add(source.row())) {
                cells.put(node, new Cell(4, source.row()));
            }
        }
        int row = 0;
        for (String node : nodes) {
            if (!cells.containsKey(node)) {
                while (rightRows.contains(row)) {
                    row++;
                }
                rightRows.add(row);
                cells.put(node, new Cell(4, row));
            }
        }
        return cells;
    }

    static String describe(List<NodeStatus> nodes) {
        return nodes.stream()
                .map(s -> "%s(epoch=%d, applied=%d)".formatted(s.reply().getNodeId(), s.reply().getEpoch(),
                        s.reply().getLastAppliedSeq()))
                .collect(Collectors.joining(", "));
    }
}
