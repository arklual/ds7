package ru.arklual.ds7.storage;

public interface DurableState {
    PersistentState readAll();

    void saveMeta(int currentTerm, String votedFor);

    void appendLog(LogEntry entry);

    void truncateLog(int newLength);

    boolean fsync();
}
