package ru.arklual.ds7.node;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import ru.arklual.ds7.common.Args;
import ru.arklual.ds7.network.DelayController;
import ru.arklual.ds7.network.PartitionController;
import ru.arklual.ds7.network.PeerTable;
import ru.arklual.ds7.network.TcpServer;
import ru.arklual.ds7.network.TcpTransport;
import ru.arklual.ds7.network.Transport;
import ru.arklual.ds7.storage.DurableState;
import ru.arklual.ds7.storage.FileDurableState;

import java.nio.file.Path;
import java.nio.file.Paths;

@SpringBootApplication(
        scanBasePackages = "ru.arklual.ds7",
        excludeName = {
            "org.springframework.shell.boot.SpringShellAutoConfiguration",
            "org.springframework.shell.boot.ShellRunnerAutoConfiguration",
            "org.springframework.shell.boot.ApplicationRunnerAutoConfiguration",
            "org.springframework.shell.boot.CommandCatalogAutoConfiguration",
            "org.springframework.shell.boot.JLineAutoConfiguration",
            "org.springframework.shell.boot.JLineShellAutoConfiguration",
            "org.springframework.shell.boot.LineReaderAutoConfiguration",
            "org.springframework.shell.boot.CompleterAutoConfiguration",
            "org.springframework.shell.boot.UserConfigAutoConfiguration",
            "org.springframework.shell.boot.ParameterResolverAutoConfiguration",
            "org.springframework.shell.boot.StandardAPIAutoConfiguration",
            "org.springframework.shell.boot.ThemingAutoConfiguration",
            "org.springframework.shell.boot.StandardCommandsAutoConfiguration",
            "org.springframework.shell.boot.ComponentFlowAutoConfiguration",
            "org.springframework.shell.boot.TerminalUIAutoConfiguration",
            "org.springframework.shell.boot.ShellContextAutoConfiguration",
            "org.springframework.shell.boot.ExitCodeAutoConfiguration"})
@ComponentScan(basePackages = "ru.arklual.ds7", excludeFilters = @ComponentScan.Filter(
        type = FilterType.REGEX, pattern = "ru\\.arklual\\.ds7\\.cli\\..*"))
public class NodeApplication {
    private static final Logger log = LoggerFactory.getLogger(NodeApplication.class);

    public static void run(String[] argv) {
        Args args = new Args(argv);
        System.setProperty("ds7.node.id",             args.require("id"));
        System.setProperty("ds7.node.port",           args.require("port"));
        System.setProperty("ds7.node.data-dir",       args.require("data-dir"));
        System.setProperty("ds7.node.peers",          args.require("peers"));
        System.setProperty("ds7.node.fsync",          args.getOrDefault("fsync", "on"));
        System.setProperty("ds7.node.election-min",   String.valueOf(args.getInt("election-min", 150)));
        System.setProperty("ds7.node.election-max",   String.valueOf(args.getInt("election-max", 300)));
        System.setProperty("ds7.node.heartbeat",      String.valueOf(args.getInt("heartbeat", 50)));
        System.setProperty("ds7.node.client-timeout", String.valueOf(args.getInt("client-timeout", 3000)));
        System.setProperty("ds7.node.rpc-timeout",    String.valueOf(args.getInt("rpc-timeout", 500)));

        SpringApplication app = new SpringApplication(NodeApplication.class);
        app.setBannerMode(Banner.Mode.OFF);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setLogStartupInfo(false);
        ConfigurableApplicationContext ctx = app.run(argv);

        int port = Integer.parseInt(System.getProperty("ds7.node.port"));
        String id = System.getProperty("ds7.node.id");
        RaftNode node = ctx.getBean(RaftNode.class);
        NodeHandler handler = ctx.getBean(NodeHandler.class);

        TcpServer server = new TcpServer(port, handler::handle);
        server.start();
        node.start();
        log.info("Node {} started on :{} (data-dir={})", id, port,
                Paths.get(System.getProperty("ds7.node.data-dir")).resolve(id));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                node.stop();
                server.close();
            } catch (Exception ignored) {
            }
        }, "node-shutdown"));
    }

    @Bean
    public PartitionController partitionController() {
        return new PartitionController();
    }

    @Bean
    public DelayController delayController() {
        return new DelayController();
    }

    @Bean
    public DurableState durableState() {
        Path dir = Paths.get(System.getProperty("ds7.node.data-dir"))
                .resolve(System.getProperty("ds7.node.id"));
        boolean fsync = "on".equalsIgnoreCase(System.getProperty("ds7.node.fsync", "on"));
        return new FileDurableState(dir, fsync);
    }

    @Bean
    public RaftConfig raftConfig() {
        PeerTable peers = PeerTable.parse(System.getProperty("ds7.node.peers"));
        return new RaftConfig(
                System.getProperty("ds7.node.id"),
                peers,
                Integer.parseInt(System.getProperty("ds7.node.election-min")),
                Integer.parseInt(System.getProperty("ds7.node.election-max")),
                Integer.parseInt(System.getProperty("ds7.node.heartbeat")),
                Integer.parseInt(System.getProperty("ds7.node.client-timeout")),
                Integer.parseInt(System.getProperty("ds7.node.rpc-timeout")));
    }

    @Bean
    public Transport transport(PartitionController partition, DelayController delay, RaftConfig config) {
        return new TcpTransport(config.selfId(), partition, delay, config.rpcTimeoutMs());
    }

    @Bean
    public RaftNode raftNode(RaftConfig config, DurableState store, Transport transport) {
        return new RaftNode(config, store, transport);
    }
}
