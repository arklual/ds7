package ru.arklual.ds7;

import ru.arklual.ds7.cli.CliApplication;
import ru.arklual.ds7.node.NodeApplication;

import java.util.Arrays;
import java.util.Map;
import java.util.function.Consumer;

public final class Ds7Application {
    private static final Map<String, Consumer<String[]>> MODES = Map.of(
            "node", NodeApplication::run,
            "cli",  CliApplication::run);

    private Ds7Application() { }

    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            System.exit(1);
        }
        Consumer<String[]> mode = MODES.get(args[0]);
        if (mode == null) {
            System.err.println("Unknown mode: " + args[0]);
            printUsage();
            System.exit(1);
        }
        mode.accept(Arrays.copyOfRange(args, 1, args.length));
    }

    private static void printUsage() {
        System.err.println("""
                Usage: java -jar ds7.jar <mode> [args...]
                  modes:
                    node --id=<n> --port=<p> --data-dir=<d> --peers=<n1=host:port,...> [--fsync on|off]
                         [--election-min <ms>] [--election-max <ms>] [--heartbeat <ms>]
                    cli  --peers=<n1=host:port,...> [--data-dir=<d>] [--jar=<path>] [--fsync on|off]
                """);
    }
}
