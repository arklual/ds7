package ru.arklual.ds7.cli;

import org.springframework.shell.standard.ShellComponent;
import org.springframework.shell.standard.ShellMethod;
import org.springframework.shell.standard.ShellOption;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

@ShellComponent
public class CliCommands {
    private final NodeClient client;
    private final ClusterLauncher launcher;
    private final ClusterConfig config;

    public CliCommands(NodeClient client, ClusterLauncher launcher, ClusterConfig config) {
        this.client = client;
        this.launcher = launcher;
        this.config = config;
    }

    @ShellMethod(key = "put", value = "Write key=value through Raft (routed to the leader)")
    public String put(String key, String value) {
        Message m = Message.of(MessageTypes.CLIENT_PUT);
        m.key = key;
        m.value = value;
        Message r = client.callLeader(m);
        if (MessageTypes.OK.equals(r.status)) {
            return "OK (committed) leader=" + client.knownLeader();
        }
        return "ERROR " + r.error + (r.value == null ? "" : " (" + r.value + ")");
    }

    @ShellMethod(key = "get", value = "Read a key from the leader")
    public String get(String key) {
        Message m = Message.of(MessageTypes.CLIENT_GET);
        m.key = key;
        Message r = client.callLeader(m);
        if (MessageTypes.OK.equals(r.status)) {
            return key + " = " + (r.value == null ? "(nil)" : r.value);
        }
        return "ERROR " + r.error + (r.value == null ? "" : " (" + r.value + ")");
    }

    @ShellMethod(key = "leader", value = "Poll all nodes and show who claims to be leader, in which term")
    public String leader() {
        Map<String, Message> all = client.queryAll(MessageTypes.LEADER_QUERY);
        StringBuilder sb = new StringBuilder();
        String leader = null;
        for (var e : all.entrySet()) {
            Message r = e.getValue();
            if (r == null) {
                sb.append(String.format("  %-4s DOWN%n", e.getKey()));
            } else {
                sb.append(String.format("  %-4s %-9s term=%s%n", e.getKey(), r.role, r.currentTerm));
                if ("LEADER".equals(r.role)) {
                    leader = e.getKey() + " (term " + r.currentTerm + ")";
                }
            }
        }
        sb.append(leader == null ? "=> no leader" : "=> leader: " + leader);
        return sb.toString();
    }

    @ShellMethod(key = "status", value = "Table of nodeId, role, currentTerm, commitIndex, log.length")
    public String status() {
        Map<String, Message> all = client.queryAll(MessageTypes.STATUS_QUERY);
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("  %-4s %-9s %-6s %-11s %-9s%n", "node", "role", "term", "commitIndex", "logLength"));
        for (var e : all.entrySet()) {
            Message r = e.getValue();
            if (r == null) {
                sb.append(String.format("  %-4s %-9s%n", e.getKey(), "DOWN"));
            } else {
                sb.append(String.format("  %-4s %-9s %-6s %-11s %-9s%n",
                        e.getKey(), r.role, r.currentTerm, r.commitIndex, r.logLength));
            }
        }
        return sb.toString().stripTrailing();
    }

    @ShellMethod(key = "logDump", value = "Dump a node's log (index, term, command, committed)")
    public String logDump(@ShellOption(defaultValue = "n1") String node) {
        Message r;
        try {
            r = client.sendTo(node, Message.of(MessageTypes.LOG_DUMP), 1500);
        } catch (RuntimeException e) {
            return node + " DOWN (" + e.getMessage() + ")";
        }
        if (!MessageTypes.OK.equals(r.status) || r.payload == null) {
            return "ERROR " + r.error;
        }
        StringBuilder sb = new StringBuilder();
        sb.append(node).append(": role=").append(r.payload.get("role"))
                .append(" term=").append(r.payload.get("currentTerm"))
                .append(" commitIndex=").append(r.payload.get("commitIndex")).append('\n');
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> entries = (List<Map<String, Object>>) r.payload.get("entries");
        if (entries == null || entries.isEmpty()) {
            sb.append("  (empty log)");
            return sb.toString();
        }
        for (Map<String, Object> e : entries) {
            sb.append(String.format("  [%s] term=%s %-18s %s%n",
                    e.get("index"), e.get("term"), e.get("command"),
                    Boolean.TRUE.equals(e.get("committed")) ? "committed" : "uncommitted"));
        }
        return sb.toString().stripTrailing();
    }

    @ShellMethod(key = "killNode", value = "Kill a node (it persists state then System.exit)")
    public String killNode(String node) {
        try {
            client.sendTo(node, Message.of(MessageTypes.KILL), 500);
        } catch (RuntimeException ignored) {
        }
        launcher.destroy(node);
        return "killed " + node;
    }

    @ShellMethod(key = "startNode", value = "(Re)start a node process with the same --data-dir")
    public String startNode(String node) {
        return launcher.start(node);
    }

    @ShellMethod(key = "startCluster", value = "Launch all node processes")
    public String startCluster() {
        return launcher.startAll();
    }

    @ShellMethod(key = "partition", value = "Network split: two comma-lists of ids stop hearing each other")
    public String partition(String group1, String group2) {
        List<String> g1 = parseIds(group1);
        List<String> g2 = parseIds(group2);
        StringBuilder sb = new StringBuilder();
        for (String id : config.peers().ids()) {
            List<String> blocked;
            if (g1.contains(id)) {
                blocked = g2;
            } else if (g2.contains(id)) {
                blocked = g1;
            } else {
                blocked = List.of();
            }
            Message m = Message.of(MessageTypes.SET_PARTITION);
            m.blockedPeers = new ArrayList<>(blocked);
            sb.append(send(id, m));
        }
        return "partition {" + group1 + "} | {" + group2 + "}\n" + sb.toString().stripTrailing();
    }

    @ShellMethod(key = "healPartition", value = "Clear all partitions on every node")
    public String healPartition() {
        StringBuilder sb = new StringBuilder();
        for (String id : config.peers().ids()) {
            sb.append(send(id, Message.of(MessageTypes.HEAL)));
        }
        return "healed\n" + sb.toString().stripTrailing();
    }

    @ShellMethod(key = "setDelay", value = "Add a sleep on a node's outgoing RPCs (ms)")
    public String setDelay(String node, long ms) {
        Message m = Message.of(MessageTypes.SET_DELAY);
        m.delayMs = ms;
        return send(node, m).strip();
    }

    @ShellMethod(key = "setElectionTimeout", value = "Set the election-timeout range (ms) on all nodes")
    public String setElectionTimeout(int minMs, int maxMs) {
        config.setElectionRange(minMs, maxMs);
        StringBuilder sb = new StringBuilder();
        for (String id : config.peers().ids()) {
            Message m = Message.of(MessageTypes.SET_ELECTION_TIMEOUT);
            m.minMs = minMs;
            m.maxMs = maxMs;
            sb.append(send(id, m));
        }
        return "election timeout -> " + minMs + ".." + maxMs + " ms\n" + sb.toString().stripTrailing();
    }

    private String send(String id, Message m) {
        try {
            client.sendTo(id, m, 700);
            return "  " + id + " ok\n";
        } catch (RuntimeException e) {
            return "  " + id + " DOWN\n";
        }
    }

    private static List<String> parseIds(String csv) {
        return Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
    }
}
