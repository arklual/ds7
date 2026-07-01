package ru.arklual.ds7.storage;

import com.fasterxml.jackson.annotation.JsonInclude;
import ru.arklual.ds7.common.JsonCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public final class FileDurableState implements DurableState {
    private final Path dir;
    private final Path metaPath;
    private final Path logPath;
    private final boolean fsync;
    private final Lock lock = new ReentrantLock();

    public FileDurableState(Path dir, boolean fsync) {
        this.dir = dir;
        this.metaPath = dir.resolve("meta");
        this.logPath = dir.resolve("log");
        this.fsync = fsync;
        try {
            Files.createDirectories(dir);

            if (!Files.exists(logPath)) {
                Files.createFile(logPath);
            }
            forceDir();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot create data dir: " + dir, e);
        }
    }

    private void forceDir() {
        if (!fsync) {
            return;
        }
        try (FileChannel dc = FileChannel.open(dir, StandardOpenOption.READ)) {
            dc.force(true);
        } catch (IOException e) {
        }
    }

    @Override
    public PersistentState readAll() {
        lock.lock();
        try {
            int term = 0;
            String votedFor = null;
            if (Files.exists(metaPath)) {
                List<String> lines = Files.readAllLines(metaPath, StandardCharsets.UTF_8);
                for (String l : lines) {
                    if (!l.isBlank()) {
                        Meta m = JsonCodec.fromJson(l, Meta.class);
                        term = m.currentTerm;
                        votedFor = m.votedFor;
                    }
                }
            }
            List<LogEntry> log = new ArrayList<>();
            if (Files.exists(logPath)) {
                for (String l : Files.readAllLines(logPath, StandardCharsets.UTF_8)) {
                    if (!l.isBlank()) {
                        log.add(JsonCodec.fromJson(l, LogEntry.class));
                    }
                }
            }
            return new PersistentState(term, votedFor, log);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read persistent state from " + dir, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void saveMeta(int currentTerm, String votedFor) {
        Meta m = new Meta();
        m.currentTerm = currentTerm;
        m.votedFor = votedFor;
        byte[] bytes = (JsonCodec.toJson(m) + "\n").getBytes(StandardCharsets.UTF_8);
        Path tmp = metaPath.resolveSibling("meta.tmp");
        lock.lock();
        try {
            try (FileChannel ch = FileChannel.open(tmp,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                ch.write(ByteBuffer.wrap(bytes));
                if (fsync) {
                    ch.force(true);
                }
            }
            Files.move(tmp, metaPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            forceDir();
        } catch (IOException e) {
            throw new IllegalStateException("saveMeta failed: " + metaPath, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void appendLog(LogEntry entry) {
        byte[] line = (JsonCodec.toJson(entry) + "\n").getBytes(StandardCharsets.UTF_8);
        lock.lock();
        try (FileChannel ch = FileChannel.open(logPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ch.write(ByteBuffer.wrap(line));
            if (fsync) {
                ch.force(true);
            }
        } catch (IOException e) {
            throw new IllegalStateException("appendLog failed: " + logPath, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void truncateLog(int newLength) {
        lock.lock();
        try {
            List<String> kept = new ArrayList<>();
            if (Files.exists(logPath)) {
                for (String l : Files.readAllLines(logPath, StandardCharsets.UTF_8)) {
                    if (!l.isBlank()) {
                        kept.add(l);
                    }
                }
            }
            if (newLength >= kept.size()) {
                return;
            }
            StringBuilder buf = new StringBuilder();
            for (int i = 0; i < newLength; i++) {
                buf.append(kept.get(i)).append('\n');
            }
            Path tmp = logPath.resolveSibling("log.tmp");
            Files.writeString(tmp, buf.toString(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            if (fsync) {
                try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
            }
            Files.move(tmp, logPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            forceDir();
        } catch (IOException e) {
            throw new IllegalStateException("truncateLog failed: " + logPath, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean fsync() {
        return fsync;
    }

    public Path logPath() {
        return logPath;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    static final class Meta {
        public int currentTerm;
        public String votedFor;
    }
}
