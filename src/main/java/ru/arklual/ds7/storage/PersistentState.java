package ru.arklual.ds7.storage;

import java.util.List;

public record PersistentState(int currentTerm, String votedFor, List<LogEntry> log) { }
