package ru.arklual.ds7.network;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

public final class TcpTransport implements Transport {
    private static final Logger log = LoggerFactory.getLogger(TcpTransport.class);

    private final PartitionController partition;
    private final DelayController delay;
    private final int timeoutMs;
    private final ExecutorService pool;

    public TcpTransport(String selfId, PartitionController partition, DelayController delay, int timeoutMs) {
        this.partition = partition;
        this.delay = delay;
        this.timeoutMs = timeoutMs;
        this.pool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "ds7-rpc-" + selfId);
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void send(Peer peer, Message request, Consumer<Message> onResponse) {
        pool.submit(() -> {
            if (partition.isBlocked(peer.id())) {
                return;
            }
            delay.apply();
            if (partition.isBlocked(peer.id())) {
                return;
            }
            try {
                Message resp = TcpClient.call(peer.host(), peer.port(), request, timeoutMs, 0);
                if (resp != null && onResponse != null) {
                    onResponse.accept(resp);
                }
            } catch (RuntimeException e) {
                log.debug("send {} -> {} dropped: {}", request.type, peer.id(), e.toString());
            }
        });
    }

    @Override
    public void close() {
        pool.shutdownNow();
    }
}
