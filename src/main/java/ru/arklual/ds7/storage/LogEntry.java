package ru.arklual.ds7.storage;

import java.util.Objects;

public final class LogEntry {
    public int term;
    public String command;

    public LogEntry() { }

    public LogEntry(int term, String command) {
        this.term = term;
        this.command = command;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LogEntry other)) {
            return false;
        }
        return term == other.term && Objects.equals(command, other.command);
    }

    @Override
    public int hashCode() {
        return Objects.hash(term, command);
    }

    @Override
    public String toString() {
        return "(" + term + ", " + command + ")";
    }
}
