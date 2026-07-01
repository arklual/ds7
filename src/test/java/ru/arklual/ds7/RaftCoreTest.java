package ru.arklual.ds7;

import org.junit.jupiter.api.Test;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;
import ru.arklual.ds7.network.Peer;
import ru.arklual.ds7.network.PeerTable;
import ru.arklual.ds7.network.Transport;
import ru.arklual.ds7.node.RaftConfig;
import ru.arklual.ds7.node.RaftNode;
import ru.arklual.ds7.node.Role;
import ru.arklual.ds7.storage.InMemoryDurableState;
import ru.arklual.ds7.storage.LogEntry;

import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftCoreTest {
    private static final String PEERS = "n1=h:1,n2=h:2,n3=h:3,n4=h:4,n5=h:5";

    private static RaftNode node(String id, ru.arklual.ds7.storage.DurableState store) {
        PeerTable peers = PeerTable.parse(PEERS);
        RaftConfig cfg = new RaftConfig(id, peers, 150, 300, 50, 3000, 500);
        return new RaftNode(cfg, store, new NoopTransport());
    }

    private static RaftNode node(String id) {
        return node(id, new InMemoryDurableState());
    }

    @Test
    void grantsVoteOncePerTermWithUpToDateLog() {
        RaftNode n = node("n1");
        Message granted = n.election().handleVoteRequest(voteReq(1, "n2", 1, 1));
        assertTrue(granted.voteGranted);
        assertEquals(1, granted.term);

        assertFalse(n.election().handleVoteRequest(voteReq(1, "n3", 1, 1)).voteGranted);

        assertTrue(n.election().handleVoteRequest(voteReq(1, "n2", 1, 1)).voteGranted);
    }

    @Test
    void deniesCandidateWithStaleLogEvenAtHigherTerm() {
        RaftNode n = node("n1");
        n.lock();
        try {
            n.appendCommand(new LogEntry(2, "put a 1"));
        } finally {
            n.unlock();
        }

        Message resp = n.election().handleVoteRequest(voteReq(5, "n2", 1, 1));
        assertFalse(resp.voteGranted);
        assertEquals(5, resp.term);
        assertEquals(5, n.currentTerm());
    }

    @Test
    void followerAppendsThenCommits() {
        RaftNode n = node("n2");
        Message ae = appendEntries(1, "n1", 0, 0, 0,
                List.of(new LogEntry(1, "put x 1"), new LogEntry(1, "put y 2")));
        Message r = n.replication().handleAppendEntries(ae);
        assertTrue(r.success);
        assertEquals(2, r.ack);
        assertEquals(2, n.logSize());
        assertEquals(0, n.commitIndex());
        assertEquals(Role.FOLLOWER, n.role());

        Message ae2 = appendEntries(1, "n1", 0, 0, 2,
                List.of(new LogEntry(1, "put x 1"), new LogEntry(1, "put y 2")));
        assertTrue(n.replication().handleAppendEntries(ae2).success);
        assertEquals(2, n.commitIndex());
    }

    @Test
    void followerRejectsWhenLogTooShortAndHintsLength() {
        RaftNode n = node("n2");
        Message ae = appendEntries(1, "n1", 1, 1, 0, List.of(new LogEntry(1, "put x 1")));
        Message r = n.replication().handleAppendEntries(ae);
        assertFalse(r.success);
        assertEquals(0, r.ack);
        assertEquals(-1, r.conflictTerm);
        assertEquals(0, r.conflictIndex);
    }

    @Test
    void followerTruncatesConflictingTail() {
        RaftNode n = node("n2");
        n.replication().handleAppendEntries(appendEntries(1, "n1", 0, 0, 0,
                List.of(new LogEntry(1, "put a 1"))));
        assertEquals(1, n.logSize());

        Message r = n.replication().handleAppendEntries(appendEntries(2, "n9", 0, 0, 0,
                List.of(new LogEntry(2, "put b 9"))));
        assertTrue(r.success);
        assertEquals(1, n.logSize());
        assertEquals(2, n.entryAt(0).term);
        assertEquals("put b 9", n.entryAt(0).command);
    }

    @Test
    void leaderOnlyCommitsCurrentTermEntryDirectly() {
        RaftNode n = node("n1");
        n.lock();
        try {
            n.appendCommand(new LogEntry(1, "put a 1"));
            n.observeTerm(5);
            n.becomeLeader();
        } finally {
            n.unlock();
        }

        ack(n, "n2", 5, 1);
        ack(n, "n3", 5, 1);
        assertEquals(0, n.commitIndex());

        n.lock();
        try {
            n.appendCommand(new LogEntry(5, "put b 2"));
        } finally {
            n.unlock();
        }
        ack(n, "n2", 5, 2);
        ack(n, "n3", 5, 2);
        assertEquals(2, n.commitIndex());

        Message get = Message.of(MessageTypes.CLIENT_GET);
        get.key = "a";
        assertEquals("1", n.handleClientGet(get).value);
    }

    @Test
    void recoveryRebuildsPersistentStateOnly() {
        InMemoryDurableState store = new InMemoryDurableState();
        RaftNode a = node("n1", store);
        a.lock();
        try {
            a.becomeCandidate();
            a.appendCommand(new LogEntry(1, "put a 1"));
            a.commitTo(1);
        } finally {
            a.unlock();
        }
        assertEquals(1, a.commitIndex());

        RaftNode b = node("n1", store);
        b.recover();
        assertEquals(1, b.currentTerm());
        assertEquals("n1", b.votedFor());
        assertEquals(1, b.logSize());
        assertEquals(Role.FOLLOWER, b.role());
        assertEquals(0, b.commitIndex());
    }

    private static void ack(RaftNode n, String follower, int term, int ackLen) {
        Message r = Message.of(MessageTypes.APPEND_ENTRIES_RESP);
        r.nodeId = follower;
        r.term = term;
        r.ack = ackLen;
        r.success = true;
        n.replication().handleAppendEntriesResponse(r);
    }

    private static Message voteReq(int term, String cand, int lastIdx, int lastTerm) {
        Message m = Message.of(MessageTypes.REQUEST_VOTE);
        m.term = term;
        m.candidateId = cand;
        m.lastLogIndex = lastIdx;
        m.lastLogTerm = lastTerm;
        return m;
    }

    private static Message appendEntries(int term, String leader, int prefixLen, int prefixTerm,
                                         int leaderCommit, List<LogEntry> suffix) {
        Message m = Message.of(MessageTypes.APPEND_ENTRIES);
        m.term = term;
        m.leaderId = leader;
        m.prefixLen = prefixLen;
        m.prefixTerm = prefixTerm;
        m.leaderCommit = leaderCommit;
        m.suffix = suffix;
        return m;
    }

    private static final class NoopTransport implements Transport {
        @Override
        public void send(Peer peer, Message request, Consumer<Message> onResponse) {
        }

        @Override
        public void close() {
        }
    }
}
