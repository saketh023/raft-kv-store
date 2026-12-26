package kvwal.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Three real nodes on localhost with real disks and sockets. */
class RaftServerTest {
    @TempDir
    Path dir;

    private final Map<Integer, InetSocketAddress> members = new TreeMap<>();
    private final Map<Integer, RaftServer> running = new TreeMap<>();

    @BeforeEach
    void startAll() throws IOException {
        List<ServerSocket> reserved = new ArrayList<>();
        for (int id = 1; id <= 3; id++) {
            ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
            reserved.add(s);
            members.put(id, new InetSocketAddress(InetAddress.getLoopbackAddress(), s.getLocalPort()));
        }
        for (ServerSocket s : reserved) {
            s.close();
        }
        for (int id : members.keySet()) {
            start(id);
        }
    }

    @AfterEach
    void stopAll() {
        running.values().forEach(RaftServer::close);
    }

    private void start(int id) throws IOException {
        running.put(id, RaftServer.start(id, members, dir.resolve("node" + id),
                new RaftServer.Options().compactionThresholdBytes(8 * 1024)));
    }

    private void stop(int id) {
        running.remove(id).close();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 20_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting until " + what);
            Thread.sleep(20);
        }
    }

    private int leader() throws InterruptedException {
        int[] found = {0};
        await("there is a leader", () -> {
            running.forEach((id, s) -> {
                if (s.status().role() == RaftCore.Role.LEADER) {
                    found[0] = id;
                }
            });
            return found[0] != 0;
        });
        return found[0];
    }

    @Test
    void clientOperationsWorkFromAnyStartingNode() throws Exception {
        for (int id : members.keySet()) {
            try (KvClient c = new KvClient(members)) {
                c.status(id); // leaves the client pointed at this node
                c.put("k", "v" + id);
                assertEquals("v" + id, c.getString("k"));
                c.delete("k");
                assertNull(c.get("k"));
                c.put("empty", new byte[0]);
                assertEquals("", c.getString("empty"));
            }
        }
    }

    @Test
    void writesContinueWhileLeadersAreStoppedAndRestarted() throws Exception {
        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        int writers = 4;
        int[] written = new int[writers];
        boolean[] stop = {false};
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < writers; t++) {
            int tid = t;
            Thread th = new Thread(() -> {
                try (KvClient c = new KvClient(members, 30_000)) {
                    while (true) {
                        synchronized (stop) {
                            if (stop[0]) {
                                return;
                            }
                        }
                        int i = written[tid];
                        c.put("t" + tid + "-" + i, "v" + i);
                        assertEquals("v" + i, c.getString("t" + tid + "-" + i));
                        written[tid]++;
                    }
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            threads.add(th);
            th.start();
        }
        for (int round = 0; round < 3; round++) {
            Thread.sleep(700);
            int l = leader();
            stop(l);
            Thread.sleep(1500);
            start(l);
        }
        synchronized (stop) {
            stop[0] = true;
        }
        for (Thread th : threads) {
            th.join();
        }
        assertTrue(errors.isEmpty(), () -> "client failed: " + errors);

        // Restart everything, so what we read back came from disk.
        for (int id : members.keySet()) {
            stop(id);
        }
        for (int id : members.keySet()) {
            start(id);
        }
        int total = 0;
        try (KvClient c = new KvClient(members)) {
            for (int t = 0; t < writers; t++) {
                assertTrue(written[t] > 0);
                for (int i = 0; i < written[t]; i++) {
                    assertEquals("v" + i, c.getString("t" + t + "-" + i));
                }
                total += written[t];
            }
        }
        System.out.printf("raft cluster: %d writes survived 3 leader changes and a full restart%n", total);
    }

    @Test
    void restartedNodeCatchesUpThroughASnapshot() throws Exception {
        int behind = leader() == 1 ? 2 : 1;
        stop(behind);
        try (KvClient c = new KvClient(members)) {
            for (int i = 0; i < 300; i++) {
                c.put("k" + i % 50, "v" + i);
            }
        }
        long target = running.get(leader()).status().commitIndex();
        assertTrue(running.get(leader()).status().snapshotIndex() > 0, "the log should have been compacted");
        start(behind);
        await("node " + behind + " caught up", () -> running.get(behind).status().appliedIndex() >= target);
        assertEquals(50, running.get(behind).status().keys());
    }

    @Test
    void withoutAMajorityOperationsFailInsteadOfLying() throws Exception {
        int l = leader();
        try (KvClient c = new KvClient(members, 3_000)) {
            c.put("k", "v");
            for (int id : members.keySet()) {
                if (id != l) {
                    stop(id);
                }
            }
            assertThrows(IOException.class, () -> c.put("k", "w"));
            assertThrows(IOException.class, () -> c.get("k"));
        }
    }
}
