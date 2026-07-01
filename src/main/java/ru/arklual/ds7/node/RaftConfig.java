package ru.arklual.ds7.node;

import ru.arklual.ds7.network.PeerTable;

public final class RaftConfig {
    private final String selfId;
    private final PeerTable peers;
    private final int heartbeatMs;
    private final int clientTimeoutMs;
    private final int rpcTimeoutMs;

    private volatile int electionMinMs;
    private volatile int electionMaxMs;

    public RaftConfig(String selfId, PeerTable peers,
                      int electionMinMs, int electionMaxMs,
                      int heartbeatMs, int clientTimeoutMs, int rpcTimeoutMs) {
        this.selfId = selfId;
        this.peers = peers;
        this.electionMinMs = electionMinMs;
        this.electionMaxMs = electionMaxMs;
        this.heartbeatMs = heartbeatMs;
        this.clientTimeoutMs = clientTimeoutMs;
        this.rpcTimeoutMs = rpcTimeoutMs;
    }

    public String selfId() {
        return selfId;
    }

    public PeerTable peers() {
        return peers;
    }

    public int electionMinMs() {
        return electionMinMs;
    }

    public int electionMaxMs() {
        return electionMaxMs;
    }

    public void setElectionTimeout(int minMs, int maxMs) {
        if (minMs <= 0 || maxMs < minMs) {
            throw new IllegalArgumentException("Bad election timeout range: " + minMs + ".." + maxMs);
        }
        this.electionMinMs = minMs;
        this.electionMaxMs = maxMs;
    }

    public int heartbeatMs() {
        return heartbeatMs;
    }

    public int clientTimeoutMs() {
        return clientTimeoutMs;
    }

    public int rpcTimeoutMs() {
        return rpcTimeoutMs;
    }

    public int majority() {
        return peers.size() / 2 + 1;
    }
}
