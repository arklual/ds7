package ru.arklual.ds7.network;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class PartitionController {
    private final Set<String> blocked = ConcurrentHashMap.newKeySet();

    public void setBlocked(Collection<String> peers) {
        blocked.clear();
        if (peers != null) {
            blocked.addAll(peers);
        }
    }

    public void heal() {
        blocked.clear();
    }

    public boolean isBlocked(String peerId) {
        return peerId != null && blocked.contains(peerId);
    }

    public Set<String> snapshot() {
        return Set.copyOf(blocked);
    }
}
