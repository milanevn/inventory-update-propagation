package edu.inventory.desktop;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Which window to open, from the environment. {@code UI_MODE=cluster} (default) is the operator window over all
 * four nodes. {@code UI_MODE=node} with {@code LOCAL_NODE=S1..S4} is the read-only window of one node: it queries
 * only that node, so each machine of a real deployment shows what its own node holds. {@code NODE_LOG_DIR} (default
 * {@code logs}) is the folder of the node logs {@code s1.log} .. {@code s4.log} the window follows to show the
 * replication; the cluster window follows those of all nodes, the node window only its own.
 */
record UiConfig(boolean nodeMode, String localNode, Map<String, String> nodes, Path logDir) {

    /** @throws IllegalArgumentException when {@code UI_MODE} or {@code LOCAL_NODE} is not valid */
    static UiConfig from(Map<String, String> env) {
        Map<String, String> all = ClusterService.addressesFrom(env);
        String dir = value(env, "NODE_LOG_DIR");
        Path logDir = Path.of(dir.isEmpty() ? "logs" : dir);
        String mode = value(env, "UI_MODE").toLowerCase(Locale.ROOT);
        if (mode.isEmpty() || mode.equals("cluster")) {
            return new UiConfig(false, null, all, logDir);
        }
        if (!mode.equals("node")) {
            throw new IllegalArgumentException("UI_MODE phải là cluster hoặc node, nhận được: " + mode);
        }
        String local = value(env, "LOCAL_NODE").toUpperCase(Locale.ROOT);
        if (!all.containsKey(local)) {
            throw new IllegalArgumentException("UI_MODE=node cần LOCAL_NODE là S1, S2, S3 hoặc S4, nhận được: "
                    + (local.isEmpty() ? "(trống)" : local));
        }
        Map<String, String> only = new LinkedHashMap<>();
        only.put(local, all.get(local));
        return new UiConfig(true, local, only, logDir);
    }

    /** The log file of each node this window shows. */
    Map<String, Path> logFiles() {
        Map<String, Path> files = new LinkedHashMap<>();
        for (String id : nodes.keySet()) {
            files.put(id, logDir.resolve(id.toLowerCase(Locale.ROOT) + ".log"));
        }
        return files;
    }

    private static String value(Map<String, String> env, String name) {
        String v = env.get(name);
        return v == null ? "" : v.trim();
    }
}
