package kvwal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import kvwal.tools.CrashWorker;

/**
 * Runs the store in a child JVM, kills it with SIGKILL (Process.destroyForcibly) while it is
 * writing, reopens the directory and checks that every acknowledged write survived and nothing
 * else appeared. Repeats for several rounds on the same directory, with a small compaction
 * threshold so kills also land during snapshots and log swaps. Every other round also appends a
 * torn partial record to the log after the kill, to exercise tail repair on a real history.
 *
 * <p>What this does and does not prove: SIGKILL ends the process but the kernel keeps its page
 * cache, so this checks the logic of logging, acknowledging, recovery and compaction under abrupt
 * termination at arbitrary points. It cannot simulate power loss, which is why FsyncPolicy.NONE
 * also passes here. Durability against power loss rests on the fsync calls, not on this test.
 */
class CrashRecoveryTest {
    @TempDir
    Path dir;

    /** Expected state built only from ACKed writes, plus each thread's possibly in-flight write. */
    private static final class Model {
        final Map<String, String> acked = new HashMap<>();
        final Map<Integer, String[]> inFlight = new HashMap<>(); // tid -> {op, key, value}
        int acks;

        synchronized void line(String l) {
            String[] p = l.split(" ");
            switch (p[0]) {
                case "TRY" -> inFlight.put(Integer.parseInt(p[1]),
                        p[2].equals("PUT") ? new String[] {"PUT", p[3], p[4]} : new String[] {"DEL", p[3], null});
                case "ACK" -> {
                    String[] op = inFlight.remove(Integer.parseInt(p[1]));
                    assertNotNull(op, "ACK without TRY: " + l);
                    if (op[0].equals("PUT")) {
                        acked.put(op[1], op[2]);
                    } else {
                        acked.remove(op[1]);
                    }
                    acks++;
                }
                default -> { }
            }
        }

        /** Checks the recovered store, then folds whichever outcome happened into the model. */
        synchronized void verifyAndSettle(KvStore store) {
            Set<String> uncertain = new HashSet<>();
            for (String[] op : inFlight.values()) {
                uncertain.add(op[1]);
            }
            for (Map.Entry<String, String> e : acked.entrySet()) {
                if (!uncertain.contains(e.getKey())) {
                    assertEquals(e.getValue(), store.getString(e.getKey()), "acknowledged write lost for " + e.getKey());
                }
            }
            for (String k : store.keys()) {
                assertTrue(acked.containsKey(k) || uncertain.contains(k), "unexpected key after recovery: " + k);
            }
            for (String[] op : inFlight.values()) {
                String actual = store.getString(op[1]);
                String before = acked.get(op[1]);
                String after = op[0].equals("PUT") ? op[2] : null;
                assertTrue(java.util.Objects.equals(actual, before) || java.util.Objects.equals(actual, after),
                        "in-flight key " + op[1] + " is " + actual + ", expected " + before + " or " + after);
                if (actual == null) {
                    acked.remove(op[1]);
                } else {
                    acked.put(op[1], actual);
                }
            }
            inFlight.clear();
        }
    }

    @ParameterizedTest(name = "{0}, {1} writer thread(s)")
    @CsvSource({"PER_WRITE, 1", "GROUP_COMMIT, 4", "NONE, 1"})
    void acknowledgedWritesSurviveSigkill(FsyncPolicy policy, int threads) throws Exception {
        int rounds = 8;
        long compactionThreshold = 4 * 1024; // small, so a slow-fsync disk still reaches it under PER_WRITE
        Random rnd = new Random(12345 + policy.ordinal());
        Model model = new Model();
        int totalAcks = 0;
        int tornTailsRepaired = 0;
        int roundsWithSnapshot = 0;

        for (int round = 0; round < rounds; round++) {
            Process child = startWorker(policy, threads, compactionThreshold, round);
            CountDownLatch ready = new CountDownLatch(1);
            List<String> errors = new ArrayList<>();
            Thread reader = new Thread(() -> {
                try (BufferedReader r = new BufferedReader(
                        new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
                    String l;
                    while ((l = r.readLine()) != null) {
                        if (l.startsWith("READY")) {
                            ready.countDown();
                        } else {
                            model.line(l);
                        }
                    }
                } catch (Throwable e) {
                    synchronized (errors) {
                        errors.add(e.toString());
                    }
                }
            });
            reader.start();
            assertTrue(ready.await(30, TimeUnit.SECONDS), "worker did not start");
            int acksBefore;
            synchronized (model) {
                acksBefore = model.acks;
            }
            Thread.sleep(150 + rnd.nextInt(500));
            // SIGKILL on Linux/macOS: no shutdown hooks, no close(). Going through the ProcessHandle
            // sends the signal without closing our end of the pipe (Process.destroyForcibly closes
            // stdout), so we can still drain the ACK lines the child wrote before it died.
            child.toHandle().destroyForcibly();
            assertTrue(child.waitFor(30, TimeUnit.SECONDS));
            reader.join(); // drain ACK lines the child wrote before it died
            assertTrue(errors.isEmpty(), errors::toString);
            assertNotEquals(3, child.exitValue(), "worker hit an exception");
            int roundAcks;
            synchronized (model) {
                roundAcks = model.acks - acksBefore;
            }
            assertTrue(roundAcks > 0, "worker made no progress before the kill");
            totalAcks += roundAcks;

            Path wal = dir.resolve(KvStore.WAL_FILE);
            if (round % 2 == 1) {
                // Simulate a torn write: append the first half of a real frame.
                byte[] frame = RecordCodec.encode(Record.put(Long.MAX_VALUE / 2, "torn", new byte[64]));
                Files.write(wal, java.util.Arrays.copyOf(frame, frame.length / 2), StandardOpenOption.APPEND);
            }

            try (KvStore store = KvStore.open(dir)) {
                model.verifyAndSettle(store);
                if (store.lastRecovery().truncated()) {
                    tornTailsRepaired++;
                }
                if (store.recoveredFromSnapshotSeq() > 0) {
                    roundsWithSnapshot++;
                }
            }
        }
        System.out.printf("crash test %s x%d: %d rounds, %d acknowledged writes verified, "
                        + "%d torn tails repaired, %d recoveries started from a snapshot%n",
                policy, threads, rounds, totalAcks, tornTailsRepaired, roundsWithSnapshot);
        assertTrue(tornTailsRepaired >= rounds / 2, "every injected torn tail should be repaired");
        assertTrue(roundsWithSnapshot > 0, "compaction should have run during the test");
    }

    private Process startWorker(FsyncPolicy policy, int threads, long threshold, int round)
            throws IOException, URISyntaxException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = Path.of(CrashWorker.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        ProcessBuilder pb = new ProcessBuilder(java, "-cp", classpath, CrashWorker.class.getName(),
                dir.toString(), policy.name(), String.valueOf(threads), "1000", String.valueOf(threshold),
                String.valueOf(round));
        pb.redirectError(ProcessBuilder.Redirect.INHERIT);
        return pb.start();
    }
}
