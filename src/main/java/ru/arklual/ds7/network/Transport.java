package ru.arklual.ds7.network;

import java.util.function.Consumer;

public interface Transport {
    void send(Peer peer, Message request, Consumer<Message> onResponse);

    void close();
}
