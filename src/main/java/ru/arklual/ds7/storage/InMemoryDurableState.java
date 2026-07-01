package ru.arklual.ds7.storage;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public final class InMemoryDurableState implements DurableState {
    private final List<LogEntry> log = new ArrayList<>();
    private int currentTerm = 0;
    private String votedFor = null;
    private final Lock lock = new ReentrantLock();

    @Override
    public PersistentState readAll() {
        lock.lock();
        try {
            return new PersistentState(currentTerm, votedFor, new ArrayList<>(log));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void saveMeta(int currentTerm, String votedFor) {
        lock.lock();
        try {
            this.currentTerm = currentTerm;
            this.votedFor = votedFor;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void appendLog(LogEntry entry) {
        lock.lock();
        try {
            log.add(entry);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void truncateLog(int newLength) {
        lock.lock();
        try {
            while (log.size() > newLength) {
                log.remove(log.size() - 1);
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean fsync() {
        return false;
    }
}
