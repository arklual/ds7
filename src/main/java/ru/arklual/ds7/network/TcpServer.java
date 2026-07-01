package ru.arklual.ds7.network;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.arklual.ds7.common.JsonCodec;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

public final class TcpServer implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(TcpServer.class);

    private final int port;
    private final Function<Message, Message> handler;
    private final ExecutorService workers;
    private final Thread listener;
    private volatile ServerSocket serverSocket;
    private volatile boolean running = true;

    public TcpServer(int port, Function<Message, Message> handler) {
        this.port = port;
        this.handler = handler;
        this.workers = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "ds7-tcp-worker");
            t.setDaemon(true);
            return t;
        });
        this.listener = new Thread(this::acceptLoop, "ds7-tcp-listener-" + port);
    }

    public void start() {
        try {
            this.serverSocket = new ServerSocket(port);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot bind TCP port " + port, e);
        }
        listener.start();
        log.info("TCP server listening on :{}", port);
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                workers.submit(() -> handleConnection(socket));
            } catch (IOException e) {
                if (running) {
                    log.warn("accept failed", e);
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (socket;
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), false)) {
            String line = in.readLine();
            if (line == null || line.isBlank()) {
                return;
            }
            Message req = JsonCodec.fromJson(line, Message.class);
            Message resp;
            try {
                resp = handler.apply(req);
            } catch (RuntimeException e) {
                log.warn("handler threw for {}: {}", req.type, e.toString());
                resp = Message.of(MessageTypes.RESPONSE);
                resp.status = MessageTypes.ERROR;
                resp.error = e.getMessage();
                resp.requestId = req.requestId;
            }
            if (resp == null) {
                return;
            }
            if (resp.requestId == null) {
                resp.requestId = req.requestId;
            }
            out.print(JsonCodec.toJson(resp));
            out.print('\n');
            out.flush();
        } catch (IOException e) {
            log.debug("connection error: {}", e.toString());
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException ignored) {
        }
        workers.shutdownNow();
    }
}
