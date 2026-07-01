package ru.arklual.ds7.network;

public final class MessageTypes {
    private MessageTypes() { }

    public static final String REQUEST_VOTE       = "REQUEST_VOTE";
    public static final String REQUEST_VOTE_RESP  = "REQUEST_VOTE_RESP";
    public static final String APPEND_ENTRIES     = "APPEND_ENTRIES";
    public static final String APPEND_ENTRIES_RESP = "APPEND_ENTRIES_RESP";

    public static final String CLIENT_PUT         = "CLIENT_PUT";
    public static final String CLIENT_GET         = "CLIENT_GET";
    public static final String RESPONSE           = "RESPONSE";

    public static final String LEADER_QUERY       = "LEADER_QUERY";
    public static final String STATUS_QUERY       = "STATUS_QUERY";
    public static final String LOG_DUMP           = "LOG_DUMP";
    public static final String KILL               = "KILL";
    public static final String SET_PARTITION      = "SET_PARTITION";
    public static final String HEAL               = "HEAL";
    public static final String SET_DELAY          = "SET_DELAY";
    public static final String SET_ELECTION_TIMEOUT = "SET_ELECTION_TIMEOUT";

    public static final String ERR_NOT_LEADER     = "NOT_LEADER";
    public static final String ERR_NO_LEADER      = "NO_LEADER";
    public static final String ERR_TIMEOUT        = "TIMEOUT";
    public static final String ERR_BAD_REQUEST    = "BAD_REQUEST";
    public static final String ERR_UNKNOWN_NODE   = "UNKNOWN_NODE";

    public static final String OK                 = "OK";
    public static final String ERROR              = "ERROR";
}
