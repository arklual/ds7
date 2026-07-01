package ru.arklual.ds7.replication;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.Peer;
import ru.arklual.ds7.node.RaftNode;
import ru.arklual.ds7.node.Role;
import ru.arklual.ds7.storage.LogEntry;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class Replication {
    private static final Logger log = LoggerFactory.getLogger(Replication.class);

    private final RaftNode node;
    private ScheduledExecutorService heartbeat;

    public Replication(RaftNode node) {
        this.node = node;
    }

    public void start() {
        heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ds7-heartbeat-" + node.selfId());
            t.setDaemon(true);
            return t;
        });
        int hb = node.config().heartbeatMs();
        heartbeat.scheduleAtFixedRate(this::heartbeatTick, hb, hb, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (heartbeat != null) {
            heartbeat.shutdownNow();
        }
    }

    private void heartbeatTick() {
        try {
            boolean leader;
            node.lock();
            try {
                leader = node.role() == Role.LEADER;
            } finally {
                node.unlock();
            }
            if (leader) {
                replicateAll();
            }
        } catch (RuntimeException e) {
            log.warn("[{}] heartbeat tick failed: {}", node.selfId(), e.toString());
        }
    }

    public void broadcastHeartbeat() {
        replicateAll();
    }

    public void replicateAll() {
        for (Peer peer : node.peers().others(node.selfId())) {
            replicateLog(peer);
        }
    }

    public void replicateLog(Peer follower) {
        Message req;
        node.lock();
        try {
            if (node.role() != Role.LEADER) {
                return;
            }
            int prefixLen = node.sentLength(follower.id());
            List<LogEntry> suffix = node.suffixFrom(prefixLen);
            int prefixTerm = node.termAt(prefixLen);
            req = Message.of(MessageTypes.APPEND_ENTRIES);
            req.term = node.currentTerm();
            req.leaderId = node.selfId();
            req.prefixLen = prefixLen;
            req.prefixTerm = prefixTerm;
            req.leaderCommit = node.commitIndex();
            req.suffix = suffix;
        } finally {
            node.unlock();
        }
        node.transport().send(follower, req, this::handleAppendEntriesResponse);
    }

    public Message handleAppendEntries(Message m) {
        int term = m.term == null ? 0 : m.term;
        int prefixLen = m.prefixLen == null ? 0 : m.prefixLen;
        int prefixTerm = m.prefixTerm == null ? 0 : m.prefixTerm;
        int leaderCommit = m.leaderCommit == null ? 0 : m.leaderCommit;
        List<LogEntry> suffix = m.suffix == null ? List.of() : m.suffix;

        Message resp;
        node.lock();
        try {
            node.observeTerm(term);
            int currentTerm = node.currentTerm();
            boolean termMatches = term == currentTerm;
            if (termMatches) {
                node.transitionToFollower(m.leaderId);
                node.resetElectionDeadline();
            }
            boolean logOk = node.logSize() >= prefixLen
                    && (prefixLen == 0 || node.termAt(prefixLen) == prefixTerm);

            resp = Message.of(MessageTypes.APPEND_ENTRIES_RESP);
            resp.nodeId = node.selfId();
            resp.term = currentTerm;
            resp.requestId = m.requestId;
            if (termMatches && logOk) {
                appendEntriesLocal(prefixLen, leaderCommit, suffix);
                resp.ack = prefixLen + suffix.size();
                resp.success = true;
            } else {
                resp.ack = 0;
                resp.success = false;
                if (termMatches) {
                    fillConflictHint(resp, prefixLen);
                }
            }
        } finally {
            node.unlock();
        }
        return resp;
    }

    private void appendEntriesLocal(int prefixLen, int leaderCommit, List<LogEntry> suffix) {
        if (!suffix.isEmpty() && node.logSize() > prefixLen) {
            int index = Math.min(node.logSize(), prefixLen + suffix.size()) - 1;
            if (node.entryAt(index).term != suffix.get(index - prefixLen).term) {
                node.truncateTo(prefixLen);
            }
        }

        if (prefixLen + suffix.size() > node.logSize()) {
            for (int i = node.logSize() - prefixLen; i < suffix.size(); i++) {
                node.appendCommand(suffix.get(i));
            }
        }

        if (leaderCommit > node.commitIndex()) {
            node.commitTo(leaderCommit);
        }
    }

    private void fillConflictHint(Message resp, int prefixLen) {
        if (node.logSize() < prefixLen) {
            resp.conflictTerm = -1;
            resp.conflictIndex = node.logSize();
        } else if (prefixLen > 0) {
            int conflictTerm = node.termAt(prefixLen);
            resp.conflictTerm = conflictTerm;
            int first = prefixLen;
            while (first > 1 && node.termAt(first - 1) == conflictTerm) {
                first--;
            }
            resp.conflictIndex = first;
        }
    }

    public void handleAppendEntriesResponse(Message resp) {
        String follower = resp.nodeId;
        boolean reReplicate = false;
        node.lock();
        try {
            if (node.observeTerm(resp.term == null ? 0 : resp.term)) {
                return;
            }
            boolean current = resp.term != null && resp.term == node.currentTerm();
            if (current && node.role() == Role.LEADER) {
                int ack = resp.ack == null ? 0 : resp.ack;
                if (Boolean.TRUE.equals(resp.success) && ack >= node.ackedLength(follower)) {
                    node.setSentLength(follower, ack);
                    node.setAckedLength(follower, ack);
                    commitLogEntries();
                } else if (!Boolean.TRUE.equals(resp.success)) {
                    node.setSentLength(follower, backtrack(follower, resp));
                    reReplicate = true;
                }
            }
        } finally {
            node.unlock();
        }
        if (reReplicate) {
            replicateLog(node.peers().get(follower));
        }
    }

    private int backtrack(String follower, Message resp) {
        int sent = node.sentLength(follower);
        int fallback = Math.max(0, sent - 1);
        if (resp.conflictTerm == null) {
            return fallback;
        }
        int candidate;
        if (resp.conflictTerm == -1) {
            candidate = resp.conflictIndex == null ? fallback : resp.conflictIndex;
        } else {
            int last = lastLengthWithTerm(resp.conflictTerm);
            candidate = last >= 0 ? last : Math.max(0, (resp.conflictIndex == null ? sent : resp.conflictIndex) - 1);
        }
        return Math.max(0, Math.min(candidate, sent - 1));
    }

    private int lastLengthWithTerm(int term) {
        for (int len = node.logSize(); len >= 1; len--) {
            if (node.termAt(len) == term) {
                return len;
            }
        }
        return -1;
    }

    private void commitLogEntries() {
        int minAcks = node.config().majority();
        int maxReady = -1;
        for (int len = node.logSize(); len > node.commitIndex(); len--) {
            if (acks(len) >= minAcks) {
                maxReady = len;
                break;
            }
        }
        if (maxReady > node.commitIndex() && node.termAt(maxReady) == node.currentTerm()) {
            node.commitTo(maxReady);
        }
    }

    private int acks(int len) {
        int count = 0;
        for (String id : node.peers().ids()) {
            if (node.ackedLength(id) >= len) {
                count++;
            }
        }
        return count;
    }
}
