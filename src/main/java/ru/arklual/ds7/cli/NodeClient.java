package ru.arklual.ds7.cli;

import ru.arklual.ds7.common.Ids;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.Peer;
import ru.arklual.ds7.network.TcpClient;

import java.util.LinkedHashMap;
import java.util.Map;

public final class NodeClient {
    private final ClusterConfig config;
    private volatile String knownLeader;

    public NodeClient(ClusterConfig config) {
        this.config = config;
    }

    public Message sendTo(String nodeId, Message m, int timeoutMs) {
        Peer peer = config.peers().get(nodeId);
        if (peer == null) {
            Message err = Message.of(MessageTypes.RESPONSE);
            err.status = MessageTypes.ERROR;
            err.error = MessageTypes.ERR_UNKNOWN_NODE;
            return err;
        }
        if (m.requestId == null) {
            m.requestId = Ids.next("cli");
        }
        return TcpClient.call(peer.host(), peer.port(), m, timeoutMs, 0);
    }

    public String findLeader() {
        String leader = null;
        int bestTerm = -1;
        for (String id : config.peers().ids()) {
            try {
                Message r = sendTo(id, Message.of(MessageTypes.LEADER_QUERY), config.queryTimeoutMs());
                int term = r.currentTerm == null ? 0 : r.currentTerm;
                if ("LEADER".equals(r.role) && term > bestTerm) {
                    bestTerm = term;
                    leader = id;
                }
            } catch (RuntimeException ignored) {
            }
        }
        knownLeader = leader;
        return leader;
    }

    public Map<String, Message> queryAll(String type) {
        Map<String, Message> out = new LinkedHashMap<>();
        for (String id : config.peers().ids()) {
            try {
                out.put(id, sendTo(id, Message.of(type), config.queryTimeoutMs()));
            } catch (RuntimeException e) {
                out.put(id, null);
            }
        }
        return out;
    }

    public Message callLeader(Message m) {
        m.requestId = Ids.next("cli");
        long deadline = System.nanoTime() + config.leaderDeadlineMs() * 1_000_000L;
        String leader = knownLeader;
        while (System.nanoTime() < deadline) {
            if (leader == null) {
                leader = findLeader();
            }
            if (leader == null) {
                sleep(120);
                continue;
            }
            try {
                Message r = sendTo(leader, m, config.leaderCallTimeoutMs());
                if (MessageTypes.OK.equals(r.status)) {
                    knownLeader = leader;
                    return r;
                }
                if (MessageTypes.ERR_NOT_LEADER.equals(r.error)) {
                    leader = r.leaderHint;
                    knownLeader = leader;
                    continue;
                }
                if (MessageTypes.ERR_NO_LEADER.equals(r.error)) {
                    leader = null;
                    knownLeader = null;
                    sleep(120);
                    continue;
                }
                return r;
            } catch (RuntimeException e) {
                leader = null;
                knownLeader = null;
                sleep(120);
            }
        }
        Message err = Message.of(MessageTypes.RESPONSE);
        err.status = MessageTypes.ERROR;
        err.error = MessageTypes.ERR_NO_LEADER;
        err.value = "no leader reached within " + config.leaderDeadlineMs() + " ms";
        return err;
    }

    public String knownLeader() {
        return knownLeader;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
