package ru.arklual.ds7.node;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.arklual.ds7.election.Election;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.PeerTable;
import ru.arklual.ds7.network.Transport;
import ru.arklual.ds7.replication.Replication;
import ru.arklual.ds7.storage.DurableState;
import ru.arklual.ds7.storage.LogEntry;
import ru.arklual.ds7.storage.PersistentState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;

public final class RaftNode {
    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);

    private final RaftConfig config;
    private final DurableState store;
    private final Transport transport;
    private final String selfId;

    private final ReentrantLock lock = new ReentrantLock();

    private int currentTerm = 0;
    private String votedFor = null;
    private final List<LogEntry> logEntries = new ArrayList<>();

    private Role role = Role.FOLLOWER;
    private int commitIndex = 0;
    private int lastApplied = 0;
    private String currentLeader = null;
    private final Map<String, String> kv = new HashMap<>();

    private final Set<String> votesReceived = new HashSet<>();

    private final Map<String, Integer> sentLength = new HashMap<>();
    private final Map<String, Integer> ackedLength = new HashMap<>();
    private final Map<Integer, CompletableFuture<String>> pendingPuts = new LinkedHashMap<>();

    private volatile long electionDeadlineNanos;

    private final Election election;
    private final Replication replication;

    public RaftNode(RaftConfig config, DurableState store, Transport transport) {
        this.config = config;
        this.store = store;
        this.transport = transport;
        this.selfId = config.selfId();
        this.election = new Election(this);
        this.replication = new Replication(this);
        resetElectionDeadline();
    }

    public void recover() {
        PersistentState s = store.readAll();
        lock.lock();
        try {
            this.currentTerm = s.currentTerm();
            this.votedFor = s.votedFor();
            this.logEntries.clear();
            this.logEntries.addAll(s.log());
            this.role = Role.FOLLOWER;
            this.commitIndex = 0;
            this.lastApplied = 0;
            this.kv.clear();
            resetElectionDeadline();
        } finally {
            lock.unlock();
        }
        log.info("[{}] recovered: term={} votedFor={} logLength={} (fsync={})",
                selfId, currentTerm, votedFor, logEntries.size(), store.fsync());
    }

    public void start() {
        recover();
        election.start();
        replication.start();
    }

    public void stop() {
        election.stop();
        replication.stop();
        transport.close();
    }

    public void lock() {
        lock.lock();
    }

    public void unlock() {
        lock.unlock();
    }

    public RaftConfig config() {
        return config;
    }

    public String selfId() {
        return selfId;
    }

    public PeerTable peers() {
        return config.peers();
    }

    public Transport transport() {
        return transport;
    }

    public Election election() {
        return election;
    }

    public Replication replication() {
        return replication;
    }

    public int currentTerm() {
        return currentTerm;
    }

    public String votedFor() {
        return votedFor;
    }

    public Role role() {
        return role;
    }

    public String currentLeader() {
        return currentLeader;
    }

    public int commitIndex() {
        return commitIndex;
    }

    public int logSize() {
        return logEntries.size();
    }

    public int lastLogTerm() {
        return logEntries.isEmpty() ? 0 : logEntries.get(logEntries.size() - 1).term;
    }

    public int termAt(int len) {
        return len <= 0 ? 0 : logEntries.get(len - 1).term;
    }

    public LogEntry entryAt(int index0) {
        return logEntries.get(index0);
    }

    public List<LogEntry> suffixFrom(int prefixLen) {
        List<LogEntry> out = new ArrayList<>();
        for (int i = prefixLen; i < logEntries.size(); i++) {
            out.add(logEntries.get(i));
        }
        return out;
    }

    public int sentLength(String peerId) {
        return sentLength.getOrDefault(peerId, 0);
    }

    public int ackedLength(String peerId) {
        return ackedLength.getOrDefault(peerId, 0);
    }

    public void setSentLength(String peerId, int len) {
        sentLength.put(peerId, len);
    }

    public void setAckedLength(String peerId, int len) {
        ackedLength.put(peerId, len);
    }

    public Set<String> votesReceived() {
        return votesReceived;
    }

    public void setCurrentLeader(String leaderId) {
        this.currentLeader = leaderId;
    }

    public boolean observeTerm(int term) {
        if (term > currentTerm) {
            log.info("[{}] term {} > currentTerm {} — step down to FOLLOWER", selfId, term, currentTerm);
            currentTerm = term;
            votedFor = null;
            store.saveMeta(currentTerm, votedFor);
            transitionToFollower(null);
            resetElectionDeadline();
            return true;
        }
        return false;
    }

    public void transitionToFollower(String leaderId) {
        if (role == Role.LEADER) {
            failPendingPuts();
        }
        role = Role.FOLLOWER;
        currentLeader = leaderId;
    }

    public void becomeCandidate() {
        currentTerm += 1;
        votedFor = selfId;
        store.saveMeta(currentTerm, votedFor);
        role = Role.CANDIDATE;
        currentLeader = null;
        votesReceived.clear();
        votesReceived.add(selfId);
        resetElectionDeadline();
        log.info("[{}] -> CANDIDATE term={} (election started)", selfId, currentTerm);
    }

    public void addVote(String voterId) {
        votesReceived.add(voterId);
    }

    public void recordVote(String candidateId) {
        votedFor = candidateId;
        store.saveMeta(currentTerm, votedFor);
    }

    public void becomeLeader() {
        role = Role.LEADER;
        currentLeader = selfId;
        sentLength.clear();
        ackedLength.clear();
        for (String id : config.peers().ids()) {
            if (id.equals(selfId)) {
                ackedLength.put(id, logEntries.size());
            } else {
                sentLength.put(id, logEntries.size());
                ackedLength.put(id, 0);
            }
        }
        log.info("[{}] -> LEADER term={} logLength={} (won majority)", selfId, currentTerm, logEntries.size());
    }

    public void appendCommand(LogEntry entry) {
        logEntries.add(entry);
        store.appendLog(entry);
        if (role == Role.LEADER) {
            ackedLength.put(selfId, logEntries.size());
        }
    }

    public void truncateTo(int len) {
        if (len >= logEntries.size()) {
            return;
        }
        while (logEntries.size() > len) {
            logEntries.remove(logEntries.size() - 1);
        }
        store.truncateLog(len);
        log.info("[{}] truncated log to length {}", selfId, len);
    }

    public void commitTo(int newCommit) {
        int target = Math.min(newCommit, logEntries.size());
        if (target <= commitIndex) {
            return;
        }
        commitIndex = target;
        while (lastApplied < commitIndex) {
            applyToStateMachine(logEntries.get(lastApplied).command);
            lastApplied++;
        }
        completePuts(commitIndex);
        log.info("[{}] commitIndex -> {} (applied through {})", selfId, commitIndex, lastApplied);
    }

    private void applyToStateMachine(String command) {
        String[] p = command.split("\\s+", 3);
        if (p.length == 3 && p[0].equals("put")) {
            kv.put(p[1], p[2]);
        } else {
            log.warn("[{}] unknown command in committed log: {}", selfId, command);
        }
    }

    public void resetElectionDeadline() {
        int min = config.electionMinMs();
        int max = config.electionMaxMs();
        int timeout = min + ThreadLocalRandom.current().nextInt(Math.max(1, max - min + 1));
        electionDeadlineNanos = System.nanoTime() + timeout * 1_000_000L;
    }

    public boolean electionTimedOut() {
        return System.nanoTime() >= electionDeadlineNanos;
    }

    public CompletableFuture<String> registerPut(int index) {
        CompletableFuture<String> f = new CompletableFuture<>();
        pendingPuts.put(index, f);
        return f;
    }

    private void completePuts(int committedLength) {
        var it = pendingPuts.entrySet().iterator();
        while (it.hasNext()) {
            var e = it.next();
            if (e.getKey() <= committedLength) {
                e.getValue().complete(MessageTypes.OK);
                it.remove();
            }
        }
    }

    private void failPendingPuts() {
        for (CompletableFuture<String> f : pendingPuts.values()) {
            f.complete(MessageTypes.ERR_NOT_LEADER);
        }
        pendingPuts.clear();
    }

    public Message handleClientPut(Message m) {
        if (m.key == null || m.value == null) {
            return error(m.requestId, MessageTypes.ERR_BAD_REQUEST, "put requires key and value");
        }
        CompletableFuture<String> future;
        lock.lock();
        try {
            if (role != Role.LEADER) {
                return notLeader(m.requestId);
            }
            String command = "put " + m.key + " " + m.value;
            appendCommand(new LogEntry(currentTerm, command));
            int index = logEntries.size();
            future = registerPut(index);
            log.info("[{}] CLIENT_PUT {}={} -> log[{}] term {}", selfId, m.key, m.value, index, currentTerm);
        } finally {
            lock.unlock();
        }
        replication.replicateAll();

        try {
            String outcome = future.get(config.clientTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS);
            if (MessageTypes.OK.equals(outcome)) {
                Message r = Message.of(MessageTypes.RESPONSE);
                r.requestId = m.requestId;
                r.status = MessageTypes.OK;
                r.value = "committed";
                return r;
            }

            lock.lock();
            try {
                return notLeader(m.requestId);
            } finally {
                lock.unlock();
            }
        } catch (java.util.concurrent.TimeoutException te) {
            return error(m.requestId, MessageTypes.ERR_TIMEOUT, "put not committed in time");
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return error(m.requestId, MessageTypes.ERR_TIMEOUT, "interrupted");
        } catch (java.util.concurrent.ExecutionException ee) {
            return error(m.requestId, MessageTypes.ERR_TIMEOUT, ee.getMessage());
        }
    }

    public Message handleClientGet(Message m) {
        lock.lock();
        try {
            if (role != Role.LEADER) {
                return notLeader(m.requestId);
            }
            Message r = Message.of(MessageTypes.RESPONSE);
            r.requestId = m.requestId;
            r.status = MessageTypes.OK;
            r.key = m.key;
            r.value = kv.get(m.key);
            return r;
        } finally {
            lock.unlock();
        }
    }

    public Message handleLeaderQuery(Message m) {
        lock.lock();
        try {
            Message r = Message.of(MessageTypes.RESPONSE);
            r.requestId = m.requestId;
            r.status = MessageTypes.OK;
            r.nodeId = selfId;
            r.role = role.name();
            r.currentTerm = currentTerm;
            r.leaderHint = currentLeader;
            return r;
        } finally {
            lock.unlock();
        }
    }

    public Message handleStatusQuery(Message m) {
        lock.lock();
        try {
            Message r = Message.of(MessageTypes.RESPONSE);
            r.requestId = m.requestId;
            r.status = MessageTypes.OK;
            r.nodeId = selfId;
            r.role = role.name();
            r.currentTerm = currentTerm;
            r.commitIndex = commitIndex;
            r.logLength = logEntries.size();
            r.leaderHint = currentLeader;
            return r;
        } finally {
            lock.unlock();
        }
    }

    public Message handleLogDump(Message m) {
        lock.lock();
        try {
            List<Object> entries = new ArrayList<>();
            for (int i = 0; i < logEntries.size(); i++) {
                Map<String, Object> e = new LinkedHashMap<>();
                e.put("index", i);
                e.put("term", logEntries.get(i).term);
                e.put("command", logEntries.get(i).command);
                e.put("committed", i < commitIndex);
                entries.add(e);
            }
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("nodeId", selfId);
            payload.put("role", role.name());
            payload.put("currentTerm", currentTerm);
            payload.put("commitIndex", commitIndex);
            payload.put("entries", entries);
            Message r = Message.of(MessageTypes.RESPONSE);
            r.requestId = m.requestId;
            r.status = MessageTypes.OK;
            r.payload = payload;
            return r;
        } finally {
            lock.unlock();
        }
    }

    public Message handleSetElectionTimeout(Message m) {
        int min = m.minMs == null ? config.electionMinMs() : m.minMs;
        int max = m.maxMs == null ? config.electionMaxMs() : m.maxMs;
        config.setElectionTimeout(min, max);
        resetElectionDeadline();
        log.info("[{}] election timeout range set to {}..{} ms", selfId, min, max);
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = m.requestId;
        r.status = MessageTypes.OK;
        return r;
    }

    private Message notLeader(String requestId) {
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = requestId;
        r.status = MessageTypes.ERROR;
        r.error = currentLeader == null ? MessageTypes.ERR_NO_LEADER : MessageTypes.ERR_NOT_LEADER;
        r.leaderHint = currentLeader;
        return r;
    }

    private Message error(String requestId, String code, String detail) {
        Message r = Message.of(MessageTypes.RESPONSE);
        r.requestId = requestId;
        r.status = MessageTypes.ERROR;
        r.error = code;
        r.value = detail;
        return r;
    }
}
