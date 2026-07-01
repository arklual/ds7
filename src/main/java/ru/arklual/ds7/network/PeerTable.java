package ru.arklual.ds7.network;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class PeerTable {
    private final Map<String, Peer> peers;

    public PeerTable(Map<String, Peer> peers) {
        this.peers = new LinkedHashMap<>(peers);
    }

    public static PeerTable parse(String spec) {
        Map<String, Peer> map = new LinkedHashMap<>();
        for (String part : spec.split(",")) {
            String s = part.trim();
            if (s.isEmpty()) {
                continue;
            }
            String[] kv = s.split("=", 2);
            if (kv.length != 2) {
                throw new IllegalArgumentException("Bad peer spec: " + part);
            }
            String[] hp = kv[1].split(":", 2);
            if (hp.length != 2) {
                throw new IllegalArgumentException("Bad host:port: " + kv[1]);
            }
            map.put(kv[0], new Peer(kv[0], hp[0], Integer.parseInt(hp[1])));
        }
        if (map.isEmpty()) {
            throw new IllegalArgumentException("Empty peer table");
        }
        return new PeerTable(map);
    }

    public Peer get(String id) {
        return peers.get(id);
    }

    public boolean contains(String id) {
        return peers.containsKey(id);
    }

    public List<Peer> others(String selfId) {
        List<Peer> out = new ArrayList<>();
        for (Peer p : peers.values()) {
            if (!p.id().equals(selfId)) {
                out.add(p);
            }
        }
        return out;
    }

    public List<String> ids() {
        return new ArrayList<>(peers.keySet());
    }

    public List<Peer> all() {
        return new ArrayList<>(peers.values());
    }

    public int size() {
        return peers.size();
    }

    public String spec() {
        StringBuilder sb = new StringBuilder();
        for (Peer p : peers.values()) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(p.id()).append('=').append(p.host()).append(':').append(p.port());
        }
        return sb.toString();
    }
}
