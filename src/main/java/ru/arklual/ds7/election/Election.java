package ru.arklual.ds7.election;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.Peer;
import ru.arklual.ds7.node.RaftNode;
import ru.arklual.ds7.node.Role;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class Election {
    private static final Logger log = LoggerFactory.getLogger(Election.class);
    private static final long TICK_MS = 10;

    private final RaftNode node;
    private ScheduledExecutorService timer;

    public Election(RaftNode node) {
        this.node = node;
    }

    public void start() {
        timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ds7-election-" + node.selfId());
            t.setDaemon(true);
            return t;
        });
        timer.scheduleAtFixedRate(this::tick, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (timer != null) {
            timer.shutdownNow();
        }
    }

    private void tick() {
        try {
            if (node.electionTimedOut()) {
                startElection();
            }
        } catch (RuntimeException e) {
            log.warn("[{}] election tick failed: {}", node.selfId(), e.toString());
        }
    }

    public void startElection() {
        int term;
        int lastLogIndex;
        int lastLogTerm;
        List<Peer> targets;
        node.lock();
        try {
            if (node.role() == Role.LEADER) {
                return;
            }
            if (!node.electionTimedOut()) {
                return;
            }
            node.becomeCandidate();
            term = node.currentTerm();
            lastLogIndex = node.logSize();
            lastLogTerm = node.lastLogTerm();
            targets = node.peers().others(node.selfId());
        } finally {
            node.unlock();
        }
        for (Peer peer : targets) {
            Message req = Message.of(MessageTypes.REQUEST_VOTE);
            req.term = term;
            req.candidateId = node.selfId();
            req.lastLogIndex = lastLogIndex;
            req.lastLogTerm = lastLogTerm;
            node.transport().send(peer, req, this::handleVoteResponse);
        }
    }

    public Message handleVoteRequest(Message m) {
        int cTerm = m.term == null ? 0 : m.term;
        int cLogIndex = m.lastLogIndex == null ? 0 : m.lastLogIndex;
        int cLogTerm = m.lastLogTerm == null ? 0 : m.lastLogTerm;
        boolean granted;
        int respTerm;
        node.lock();
        try {
            node.observeTerm(cTerm);
            int myLastTerm = node.lastLogTerm();
            boolean logOk = (cLogTerm > myLastTerm)
                    || (cLogTerm == myLastTerm && cLogIndex >= node.logSize());
            boolean termOk = cTerm == node.currentTerm();
            boolean notVotedElsewhere = node.votedFor() == null || node.votedFor().equals(m.candidateId);
            granted = termOk && logOk && notVotedElsewhere;
            if (granted) {
                node.recordVote(m.candidateId);
                node.resetElectionDeadline();
            }
            respTerm = node.currentTerm();
        } finally {
            node.unlock();
        }
        log.info("[{}] RequestVote from {} (term={}, lastLog={}/{}) -> {}",
                node.selfId(), m.candidateId, cTerm, cLogTerm, cLogIndex, granted ? "GRANTED" : "denied");
        Message resp = Message.of(MessageTypes.REQUEST_VOTE_RESP);
        resp.nodeId = node.selfId();
        resp.term = respTerm;
        resp.voteGranted = granted;
        resp.requestId = m.requestId;
        return resp;
    }

    public void handleVoteResponse(Message resp) {
        boolean becameLeader = false;
        node.lock();
        try {
            if (node.observeTerm(resp.term == null ? 0 : resp.term)) {
                return;
            }
            boolean current = resp.term != null && resp.term == node.currentTerm();
            if (node.role() == Role.CANDIDATE && current && Boolean.TRUE.equals(resp.voteGranted)) {
                node.addVote(resp.nodeId);
                if (node.votesReceived().size() >= node.config().majority()) {
                    node.becomeLeader();
                    becameLeader = true;
                }
            }
        } finally {
            node.unlock();
        }
        if (becameLeader) {
            node.replication().broadcastHeartbeat();
        }
    }
}
