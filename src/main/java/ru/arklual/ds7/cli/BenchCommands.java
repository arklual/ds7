package ru.arklual.ds7.cli;

import org.springframework.shell.standard.ShellComponent;
import org.springframework.shell.standard.ShellMethod;
import org.springframework.shell.standard.ShellOption;
import ru.arklual.ds7.network.Message;
import ru.arklual.ds7.network.MessageTypes;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

@ShellComponent
public class BenchCommands {
    private static final String CSV_HEADER =
            "part,scenario,liveNodes,electionTimeoutMs,fsync,threads,totalOps,"
            + "throughputOpsSec,avgMs,p50Ms,p95Ms,p99Ms,failoverMs";

    private final NodeClient client;
    private final ClusterConfig config;

    public BenchCommands(NodeClient client, ClusterConfig config) {
        this.client = client;
        this.config = config;
    }

    @ShellMethod(key = "bench", value = "Run a put/get load and record throughput + latency percentiles")
    public String bench(
            @ShellOption(value = "--puts", defaultValue = "10000") int puts,
            @ShellOption(value = "--threads", defaultValue = "100") int threads,
            @ShellOption(value = "--read-ratio", defaultValue = "0.0") double readRatio,
            @ShellOption(value = "--part", defaultValue = "A") String part,
            @ShellOption(value = "--scenario", defaultValue = "default") String scenario,
            @ShellOption(value = "--results-csv", defaultValue = "benchmarks/results.csv") String resultsCsv)
            throws IOException {
        int liveNodes = countLive();

        Message seed = Message.of(MessageTypes.CLIENT_PUT);
        seed.key = "bench_seed";
        seed.value = "0";
        client.callLeader(seed);

        long[] latencies = new long[puts];
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger err = new AtomicInteger();
        AtomicInteger idx = new AtomicInteger();

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(puts);
        long t0 = System.currentTimeMillis();
        for (int i = 0; i < puts; i++) {
            pool.submit(() -> {
                int myIdx = idx.getAndIncrement();
                boolean read = ThreadLocalRandom.current().nextDouble() < readRatio;
                long start = System.nanoTime();
                try {
                    Message m;
                    if (read) {
                        m = Message.of(MessageTypes.CLIENT_GET);
                        m.key = "bench_seed";
                    } else {
                        m = Message.of(MessageTypes.CLIENT_PUT);
                        m.key = "bench_" + myIdx;
                        m.value = Integer.toString(myIdx);
                    }
                    Message r = client.callLeader(m);
                    if (MessageTypes.OK.equals(r.status)) {
                        ok.incrementAndGet();
                    } else {
                        err.incrementAndGet();
                    }
                } catch (RuntimeException e) {
                    err.incrementAndGet();
                } finally {
                    latencies[myIdx] = (System.nanoTime() - start) / 1_000_000;
                    latch.countDown();
                }
            });
        }
        await(latch);
        pool.shutdown();
        long elapsedMs = Math.max(1, System.currentTimeMillis() - t0);

        long[] sorted = latencies.clone();
        java.util.Arrays.sort(sorted);
        long sum = 0;
        for (long l : sorted) {
            sum += l;
        }
        long avg = sum / Math.max(1, sorted.length);
        long p50 = percentile(sorted, 50);
        long p95 = percentile(sorted, 95);
        long p99 = percentile(sorted, 99);
        double throughput = ok.get() / (elapsedMs / 1000.0);

        appendCsv(Paths.get(resultsCsv), part, scenario, liveNodes, electionLabel(),
                config.fsync(), threads, puts, throughput, avg, p50, p95, p99, "");

        return String.format(Locale.ROOT,
                "part=%s scenario=%s liveNodes=%d fsync=%s threads=%d ops=%d readRatio=%.2f%n"
                + "  throughput=%.1f ops/s, avg=%dms p50=%dms p95=%dms p99=%dms (ok=%d err=%d)",
                part, scenario, liveNodes, config.fsync(), threads, puts, readRatio,
                throughput, avg, p50, p95, p99, ok.get(), err.get());
    }

    @ShellMethod(key = "benchFailover", value = "Kill the leader and time the first successful put after")
    public String benchFailover(
            @ShellOption(value = "--scenario", defaultValue = "failover") String scenario,
            @ShellOption(value = "--results-csv", defaultValue = "benchmarks/results.csv") String resultsCsv)
            throws IOException {
        String leader = client.findLeader();
        if (leader == null) {
            return "no leader to kill — start the cluster and wait for an election first";
        }
        try {
            client.sendTo(leader, Message.of(MessageTypes.KILL), 500);
        } catch (RuntimeException ignored) {
        }

        waitUntilDead(leader, 3000);
        long t0 = System.currentTimeMillis();
        Message probe = Message.of(MessageTypes.CLIENT_PUT);
        probe.key = "failover_probe";
        probe.value = Long.toString(t0);
        Message r = client.callLeader(probe);
        long failoverMs = System.currentTimeMillis() - t0;
        if (!MessageTypes.OK.equals(r.status)) {
            return "failover put failed: " + r.error;
        }
        int liveNodes = countLive();
        appendCsv(Paths.get(resultsCsv), "B", scenario, liveNodes, electionLabel(),
                config.fsync(), 1, 1, 0, failoverMs, failoverMs, failoverMs, failoverMs, Long.toString(failoverMs));
        return String.format(Locale.ROOT,
                "killed %s; new leader %s served a put after %d ms (election timeout %s)",
                leader, client.knownLeader(), failoverMs, electionLabel());
    }

    private void waitUntilDead(String nodeId, long capMs) {
        long deadline = System.currentTimeMillis() + capMs;
        while (System.currentTimeMillis() < deadline) {
            try {
                client.sendTo(nodeId, Message.of(MessageTypes.STATUS_QUERY), 200);
            } catch (RuntimeException e) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private int countLive() {
        int live = 0;
        for (Message r : client.queryAll(MessageTypes.STATUS_QUERY).values()) {
            if (r != null) {
                live++;
            }
        }
        return live;
    }

    private String electionLabel() {
        return config.electionMin() + "-" + config.electionMax();
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static long percentile(long[] sorted, int p) {
        if (sorted.length == 0) {
            return 0;
        }
        int i = Math.min(sorted.length - 1, (int) Math.ceil(p / 100.0 * sorted.length) - 1);
        return sorted[Math.max(0, i)];
    }

    private static void appendCsv(Path path, String part, String scenario, int liveNodes,
                                  String electionTimeout, String fsync, int threads, int totalOps,
                                  double throughput, long avg, long p50, long p95, long p99,
                                  String failoverMs) throws IOException {
        Files.createDirectories(path.getParent());
        boolean exists = Files.exists(path) && Files.size(path) > 0;
        StringBuilder sb = new StringBuilder();
        if (!exists) {
            sb.append(CSV_HEADER).append('\n');
        }
        sb.append(part).append(',')
          .append(scenario).append(',')
          .append(liveNodes).append(',')
          .append(electionTimeout).append(',')
          .append(fsync).append(',')
          .append(threads).append(',')
          .append(totalOps).append(',')
          .append(String.format(Locale.ROOT, "%.2f", throughput)).append(',')
          .append(avg).append(',')
          .append(p50).append(',')
          .append(p95).append(',')
          .append(p99).append(',')
          .append(failoverMs).append('\n');
        Files.writeString(path, sb.toString(),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }
}
