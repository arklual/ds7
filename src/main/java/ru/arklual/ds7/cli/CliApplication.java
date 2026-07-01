package ru.arklual.ds7.cli;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import ru.arklual.ds7.common.Args;
import ru.arklual.ds7.network.PeerTable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

@SpringBootApplication
public class CliApplication {
    private static final String[] CLUSTER_OPTS = {
        "--peers", "--data-dir", "--jar", "--fsync", "--election-min", "--election-max"
    };

    public static void run(String[] argv) {
        Args args = new Args(argv);
        System.setProperty("ds7.cli.peers",        args.require("peers"));
        System.setProperty("ds7.cli.data-dir",     args.getOrDefault("data-dir", "data"));
        System.setProperty("ds7.cli.jar",          args.getOrDefault("jar", defaultJar()));
        System.setProperty("ds7.cli.fsync",        args.getOrDefault("fsync", "on"));
        System.setProperty("ds7.cli.election-min", String.valueOf(args.getInt("election-min", 150)));
        System.setProperty("ds7.cli.election-max", String.valueOf(args.getInt("election-max", 300)));

        String[] shellArgs = Arrays.stream(argv)
                .filter(a -> Arrays.stream(CLUSTER_OPTS).noneMatch(a::startsWith))
                .toArray(String[]::new);

        System.setProperty("spring.main.log-startup-info", "false");
        System.setProperty("logging.level.root", "WARN");
        System.setProperty("logging.level.org.jline", "ERROR");
        System.setProperty("logging.level.org.springframework", "WARN");

        System.setProperty("spring.shell.interactive.enabled", shellArgs.length == 0 ? "true" : "false");
        SpringApplication.run(CliApplication.class, shellArgs);
    }

    private static String defaultJar() {
        Path candidate = Paths.get("target", "ds7-0.0.1-SNAPSHOT.jar");
        if (Files.exists(candidate)) {
            return candidate.toString();
        }
        return candidate.toString();
    }

    @Bean
    public ClusterConfig clusterConfig() {
        PeerTable peers = PeerTable.parse(System.getProperty("ds7.cli.peers"));
        return new ClusterConfig(
                peers,
                System.getProperty("ds7.cli.data-dir"),
                System.getProperty("ds7.cli.jar"),
                System.getProperty("ds7.cli.fsync"),
                Integer.parseInt(System.getProperty("ds7.cli.election-min")),
                Integer.parseInt(System.getProperty("ds7.cli.election-max")));
    }

    @Bean
    public NodeClient nodeClient(ClusterConfig config) {
        return new NodeClient(config);
    }

    @Bean
    public ClusterLauncher clusterLauncher(ClusterConfig config) {
        return new ClusterLauncher(config);
    }
}
