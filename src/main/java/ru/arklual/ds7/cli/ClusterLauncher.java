package ru.arklual.ds7.cli;

import ru.arklual.ds7.network.Peer;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class ClusterLauncher {
    private final ClusterConfig config;
    private final Map<String, Process> processes = new ConcurrentHashMap<>();

    public ClusterLauncher(ClusterConfig config) {
        this.config = config;
    }

    public String start(String id) {
        Peer peer = config.peers().get(id);
        if (peer == null) {
            return "unknown node: " + id;
        }
        Process existing = processes.get(id);
        if (existing != null && existing.isAlive()) {
            return id + " already running (pid " + existing.pid() + ")";
        }
        String javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        List<String> cmd = new ArrayList<>(List.of(
                javaBin, "-jar", config.jar(), "node",
                "--id=" + id,
                "--port=" + peer.port(),
                "--data-dir=" + config.dataDir(),
                "--peers=" + config.peers().spec(),
                "--fsync=" + config.fsync(),
                "--election-min=" + config.electionMin(),
                "--election-max=" + config.electionMax()));
        try {
            Path out = Paths.get(config.dataDir());
            Files.createDirectories(out);
            File logFile = out.resolve(id + ".out").toFile();
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile));
            pb.redirectError(ProcessBuilder.Redirect.appendTo(logFile));
            Process p = pb.start();
            processes.put(id, p);
            return "started " + id + " (pid " + p.pid() + ", port " + peer.port() + ", log " + logFile + ")";
        } catch (IOException e) {
            return "failed to start " + id + ": " + e.getMessage();
        }
    }

    public String startAll() {
        StringBuilder sb = new StringBuilder();
        for (String id : config.peers().ids()) {
            sb.append(start(id)).append('\n');
        }
        return sb.toString().trim();
    }

    public void destroy(String id) {
        Process p = processes.remove(id);
        if (p != null) {
            p.destroyForcibly();
        }
    }

    public boolean isTracked(String id) {
        Process p = processes.get(id);
        return p != null && p.isAlive();
    }
}
