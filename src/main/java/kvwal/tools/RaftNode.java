package kvwal.tools;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

import kvwal.raft.RaftServer;

/**
 * Runs one cluster node until it is killed.
 *
 * <p>Usage: RaftNode id dir members [normal|verbose|off], where members is the same on every node:
 * {@code 1=localhost:7001,2=localhost:7002,3=localhost:7003}. The last argument says how much to
 * print; verbose adds heartbeats.
 */
public final class RaftNode {
    public static void main(String[] args) throws Exception {
        RaftServer.LogLevel level = args.length == 3 ? RaftServer.LogLevel.NORMAL
                : args.length == 4 ? parseLevel(args[3]) : null;
        if (level == null) {
            System.err.println("usage: RaftNode <id> <dir> <id=host:port,...> [normal|verbose|off]");
            System.exit(2);
        }
        int id = Integer.parseInt(args[0]);
        Map<Integer, InetSocketAddress> members = parseMembers(args[2]);
        if (!members.containsKey(id)) {
            System.err.println("node " + id + " is not in the member list");
            System.exit(2);
        }
        RaftServer server = RaftServer.start(id, members, Path.of(args[1]), new RaftServer.Options().logLevel(level));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        System.out.println("node " + id + " listening on " + members.get(id));
        server.join();
        if (server.failure() != null) {
            Runtime.getRuntime().halt(1);
        }
    }

    private static RaftServer.LogLevel parseLevel(String s) {
        for (RaftServer.LogLevel l : RaftServer.LogLevel.values()) {
            if (l.name().equalsIgnoreCase(s)) {
                return l;
            }
        }
        return null;
    }

    static Map<Integer, InetSocketAddress> parseMembers(String s) {
        Map<Integer, InetSocketAddress> members = new TreeMap<>();
        for (String part : s.split(",")) {
            int eq = part.indexOf('=');
            int colon = part.lastIndexOf(':');
            if (eq < 1 || colon < eq) {
                throw new IllegalArgumentException("expected id=host:port, got: " + part);
            }
            int id = Integer.parseInt(part.substring(0, eq).trim());
            InetSocketAddress a = new InetSocketAddress(part.substring(eq + 1, colon),
                    Integer.parseInt(part.substring(colon + 1).trim()));
            if (members.put(id, a) != null) {
                throw new IllegalArgumentException("node " + id + " is listed twice");
            }
        }
        return members;
    }
}
