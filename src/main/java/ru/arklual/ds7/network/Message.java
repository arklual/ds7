package ru.arklual.ds7.network;

import com.fasterxml.jackson.annotation.JsonInclude;
import ru.arklual.ds7.storage.LogEntry;

import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public final class Message {
    public String type;
    public String requestId;

    public Integer term;
    public String candidateId;
    public Integer lastLogIndex;
    public Integer lastLogTerm;
    public String nodeId;
    public Boolean voteGranted;

    public String leaderId;
    public Integer prefixLen;
    public Integer prefixTerm;
    public Integer leaderCommit;
    public List<LogEntry> suffix;
    public Integer ack;
    public Boolean success;
    public Integer conflictTerm;
    public Integer conflictIndex;

    public String key;
    public String value;
    public String status;
    public String error;
    public String leaderHint;
    public List<String> blockedPeers;
    public Long delayMs;
    public Integer minMs;
    public Integer maxMs;

    public String role;
    public Integer currentTerm;
    public Integer commitIndex;
    public Integer logLength;
    public Map<String, Object> payload;

    public Message() { }

    public static Message of(String type) {
        Message m = new Message();
        m.type = type;
        return m;
    }

    public String sender() {
        if (candidateId != null) {
            return candidateId;
        }
        if (leaderId != null) {
            return leaderId;
        }
        return nodeId;
    }
}
