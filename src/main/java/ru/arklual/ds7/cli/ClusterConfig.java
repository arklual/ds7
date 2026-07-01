package ru.arklual.ds7.cli;

import ru.arklual.ds7.network.PeerTable;

public final class ClusterConfig {
    private final PeerTable peers;
    private final String dataDir;
    private final String jar;
    private final String fsync;
    private int electionMin;
    private int electionMax;

    private final int queryTimeoutMs = 400;
    private final int leaderCallTimeoutMs = 4500;
    private final int leaderDeadlineMs = 9000;

    public ClusterConfig(PeerTable peers, String dataDir, String jar, String fsync,
                         int electionMin, int electionMax) {
        this.peers = peers;
        this.dataDir = dataDir;
        this.jar = jar;
        this.fsync = fsync;
        this.electionMin = electionMin;
        this.electionMax = electionMax;
    }

    public PeerTable peers() {
        return peers;
    }

    public String dataDir() {
        return dataDir;
    }

    public String jar() {
        return jar;
    }

    public String fsync() {
        return fsync;
    }

    public int electionMin() {
        return electionMin;
    }

    public int electionMax() {
        return electionMax;
    }

    public void setElectionRange(int min, int max) {
        this.electionMin = min;
        this.electionMax = max;
    }

    public int queryTimeoutMs() {
        return queryTimeoutMs;
    }

    public int leaderCallTimeoutMs() {
        return leaderCallTimeoutMs;
    }

    public int leaderDeadlineMs() {
        return leaderDeadlineMs;
    }
}
