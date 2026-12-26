package kvwal.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * A whole cluster in one thread with a simulated network and simulated crashes. Everything random
 * comes from one seed, so a failure replays exactly. The Raft safety properties are checked as
 * things happen. The state machine is a running hash of every applied command.
 */
final class SimCluster {
    final class Node {
        final int id;
        final MemoryStorage storage = new MemoryStorage();
        RaftCore core; // null while crashed
        long applied;
        long hash;

        Node(int id) {
            this.id = id;
        }
    }

    private record InFlight(long due, Message message) {
    }

    /** Someone proposed this; {@code term} tells our entry apart from another at the same index. */
    record Proposal(long index, long term) {
    }

    final Random rnd;
    final Map<Integer, Node> nodes = new TreeMap<>();
    double dropRate;
    double duplicateRate;
    int maxDelay = 1;
    int compactEvery = Integer.MAX_VALUE;
    /** Nodes in different groups can't talk. */
    final Map<Integer, Integer> group = new HashMap<>();
    private List<InFlight> network = new ArrayList<>();
    private long now;

    private final Map<Long, Integer> leaderOfTerm = new HashMap<>();
    /** What was applied at each index, by whichever node got there first. */
    final Map<Long, LogEntry> history = new HashMap<>();
    private final Map<Long, Long> hashAt = new HashMap<>();
    /** Highest index applied anywhere: every write a client could have seen acknowledged. */
    long acknowledged;
    private final Map<Long, Long> readFloor = new HashMap<>();
    private long nextRead;
    int readsServed;
    int snapshotsInstalled;

    SimCluster(int size, long seed) throws IOException {
        rnd = new Random(seed);
        for (int i = 1; i <= size; i++) {
            nodes.put(i, new Node(i));
            group.put(i, 0);
        }
        for (Node n : nodes.values()) {
            restart(n.id);
        }
    }

    void crash(int id) {
        Node n = nodes.get(id);
        n.core = null;
        n.storage.crash();
    }

    void restart(int id) throws IOException {
        Node n = nodes.get(id);
        Set<Integer> members = IntStream.rangeClosed(1, nodes.size()).boxed().collect(Collectors.toSet());
        // Tiny limits, so batching and flow control are exercised too.
        n.core = new RaftCore(new RaftCore.Config(id, members, 10, 2, 200, 8), n.storage, new Random(rnd.nextLong()));
        n.applied = 0;
        n.hash = 0;
    }

    void heal() {
        group.replaceAll((k, v) -> 0);
        dropRate = 0;
        duplicateRate = 0;
        maxDelay = 1;
    }

    void isolate(int... ids) {
        for (int id : ids) {
            group.put(id, 1);
        }
    }

    /** One tick everywhere, with message delivery. */
    void step() throws IOException {
        now++;
        List<InFlight> arriving = new ArrayList<>();
        List<InFlight> later = new ArrayList<>();
        for (InFlight f : network) {
            (f.due() <= now ? arriving : later).add(f);
        }
        network = later;
        if (maxDelay > 1) {
            java.util.Collections.shuffle(arriving, rnd);
        }
        for (InFlight f : arriving) {
            Message m = f.message();
            Node to = nodes.get(m.to());
            if (to.core != null && group.get(m.from()).equals(group.get(m.to()))) {
                to.core.receive(m);
                if (rnd.nextInt(3) > 0) { // sometimes handle several messages per drain
                    drain(to);
                }
            }
        }
        for (Node n : nodes.values()) {
            if (n.core != null) {
                n.core.tick();
                drain(n);
            }
        }
    }

    void run(int ticks) throws IOException {
        for (int i = 0; i < ticks; i++) {
            step();
        }
    }

    private void drain(Node n) throws IOException {
        RaftCore.Output out = n.core.drain();
        for (Message m : out.messages()) {
            for (int copies = rnd.nextDouble() < duplicateRate ? 2 : 1; copies > 0; copies--) {
                if (rnd.nextDouble() >= dropRate) {
                    network.add(new InFlight(now + 1 + rnd.nextInt(maxDelay), m));
                }
            }
        }
        if (n.core.role() == RaftCore.Role.LEADER) {
            Integer other = leaderOfTerm.putIfAbsent(n.core.term(), n.id);
            assertTrue(other == null || other == n.id, "two leaders in term " + n.core.term());
        }
        if (out.snapshot() != null) {
            ByteBuffer b = ByteBuffer.wrap(out.snapshot().data());
            n.hash = b.getLong();
            n.applied = out.snapshot().index();
            assertEquals(hashAt.get(n.applied), n.hash, "snapshot differs from the applied history");
            snapshotsInstalled++;
        }
        for (LogEntry e : out.committed()) {
            assertEquals(n.applied + 1, e.index(), "applied out of order");
            LogEntry first = history.putIfAbsent(e.index(), e);
            assertTrue(first == null || (first.term() == e.term()
                    && java.util.Arrays.equals(first.command(), e.command())),
                    () -> "node " + n.id + " applied " + e + " where " + first + " was applied before");
            n.applied = e.index();
            n.hash = n.hash * 31 + java.util.Arrays.hashCode(e.command()) + e.term();
            hashAt.putIfAbsent(n.applied, n.hash);
        }
        acknowledged = Math.max(acknowledged, n.applied);
        for (long r : out.readyReads()) {
            long floor = readFloor.remove(r);
            assertTrue(n.applied >= floor,
                    "stale read: node " + n.id + " is at " + n.applied + ", but " + floor + " was acknowledged");
            readsServed++;
        }
        out.failedReads().forEach(readFloor::remove);
        if (n.core.appliedIndex() - n.core.snapshotIndex() >= compactEvery) {
            n.core.compact(n.applied, ByteBuffer.allocate(8).putLong(n.hash).array());
        }
    }

    Proposal propose(int id, byte[] command) throws IOException {
        RaftCore c = nodes.get(id).core;
        long index = c == null ? -1 : c.propose(command);
        return index < 0 ? null : new Proposal(index, c.term());
    }

    void read(int id) {
        RaftCore c = nodes.get(id).core;
        if (c != null && c.requestRead(nextRead)) {
            readFloor.put(nextRead++, acknowledged);
        }
    }

    boolean committed(Proposal p) {
        LogEntry e = history.get(p.index());
        return e != null && e.term() == p.term();
    }

    /** The live leader with the highest term, or null. */
    Node leader() {
        Node best = null;
        for (Node n : nodes.values()) {
            if (n.core != null && n.core.role() == RaftCore.Role.LEADER
                    && (best == null || n.core.term() > best.core.term())) {
                best = n;
            }
        }
        return best;
    }

    Node awaitLeader() throws IOException {
        for (int i = 0; i < 500; i++) {
            Node l = leader();
            if (l != null) {
                return l;
            }
            step();
        }
        return fail("no leader after 500 ticks");
    }

    /** With faults gone, the cluster must accept a write and every node must end up identical. */
    void assertRecovers() throws IOException {
        heal();
        for (Node n : nodes.values()) {
            if (n.core == null) {
                restart(n.id);
            }
        }
        Proposal p = null;
        for (int i = 0; i < 1000; i++) {
            step();
            if (p == null || !committed(p)) {
                Node l = leader();
                if (l != null && (p == null || l.core.term() != p.term())) {
                    p = propose(l.id, new byte[] {42});
                }
            } else {
                Set<Long> hashes = new HashSet<>();
                Set<Long> positions = new HashSet<>();
                for (Node n : nodes.values()) {
                    hashes.add(n.hash);
                    positions.add(n.applied);
                }
                if (hashes.size() == 1 && positions.size() == 1) {
                    return;
                }
            }
        }
        fail("cluster did not converge after healing");
    }
}
