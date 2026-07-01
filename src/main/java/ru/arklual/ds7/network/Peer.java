package ru.arklual.ds7.network;

public record Peer(String id, String host, int port) {
    @Override
    public String toString() {
        return id + "@" + host + ":" + port;
    }
}
