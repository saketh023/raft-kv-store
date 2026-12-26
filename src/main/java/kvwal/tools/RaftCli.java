package kvwal.tools;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;

import kvwal.raft.KvClient;

/** One command against a cluster: {@code RaftCli members get k | put k v | delete k | status}. */
public final class RaftCli {
    public static void main(String[] args) throws Exception {
        String op = args.length < 2 ? "" : args[1];
        int expected = switch (op) {
            case "status" -> 2;
            case "get", "delete" -> 3;
            case "put" -> 4;
            default -> -1;
        };
        if (args.length != expected) {
            System.err.println("usage: RaftCli <id=host:port,...> get <key> | put <key> <value> | delete <key> | status");
            System.exit(2);
        }
        Map<Integer, InetSocketAddress> members = RaftNode.parseMembers(args[0]);
        try (KvClient client = new KvClient(members)) {
            switch (op) {
                case "get" -> {
                    String v = client.getString(args[2]);
                    if (v == null) {
                        System.err.println("not found");
                        System.exit(1);
                    }
                    System.out.println(v);
                }
                case "put" -> client.put(args[2], args[3]);
                case "delete" -> client.delete(args[2]);
                default -> {
                    for (int id : members.keySet()) {
                        try {
                            System.out.println(client.status(id));
                        } catch (IOException e) {
                            System.out.println("node " + id + " is down: " + e.getMessage());
                        }
                    }
                }
            }
        }
    }
}
