package ru.arklual.ds7.network;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.arklual.ds7.common.JsonCodec;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

public final class TcpClient {
    private static final Logger log = LoggerFactory.getLogger(TcpClient.class);

    private TcpClient() { }

    public static Message call(String host, int port, Message req, int timeoutMs, int retries) {
        IOException last = null;
        for (int attempt = 0; attempt <= retries; attempt++) {
            try {
                return doCall(host, port, req, timeoutMs);
            } catch (IOException e) {
                last = e;
                log.debug("RPC {} -> {}:{} attempt {} failed: {}", req.type, host, port, attempt, e.toString());
            }
        }
        throw new RpcException("RPC to " + host + ":" + port + " failed after " + (retries + 1) + " attempts", last);
    }

    private static Message doCall(String host, int port, Message req, int timeoutMs) throws IOException {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), timeoutMs);
            s.setSoTimeout(timeoutMs);
            try (PrintWriter out = new PrintWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8), false);
                 BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8))) {
                out.print(JsonCodec.toJson(req));
                out.print('\n');
                out.flush();
                String line = in.readLine();
                if (line == null) {
                    throw new IOException("connection closed without response");
                }
                return JsonCodec.fromJson(line, Message.class);
            }
        } catch (SocketTimeoutException te) {
            throw new IOException("socket timeout", te);
        }
    }

    public static final class RpcException extends RuntimeException {
        public RpcException(String msg, Throwable cause) {
            super(msg, cause);
        }
    }
}
