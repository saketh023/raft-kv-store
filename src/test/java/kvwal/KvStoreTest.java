package kvwal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class KvStoreTest {
    @TempDir
    Path dir;

    private static KvStore.Options opts(FsyncPolicy p) {
        return new KvStore.Options().fsync(p);
    }

    @Test
    void putGetDeleteOverwrite() throws IOException {
        try (KvStore s = KvStore.open(dir)) {
            assertNull(s.get("a"));
            s.put("a", "1");
            s.put("b", "2");
            s.put("a", "3");
            s.delete("b");
            s.delete("never-existed");
            assertEquals("3", s.getString("a"));
            assertNull(s.get("b"));
            assertEquals(1, s.size());
        }
    }

    @Test
    void returnedAndStoredValuesAreDefensiveCopies() throws IOException {
        try (KvStore s = KvStore.open(dir)) {
            byte[] v = {1, 2, 3};
            s.put("k", v);
            v[0] = 99;
            byte[] got = s.get("k");
            assertEquals(1, got[0]);
            got[1] = 99;
            assertEquals(2, s.get("k")[1]);
        }
    }

    @ParameterizedTest
    @EnumSource(FsyncPolicy.class)
    void stateSurvivesReopen(FsyncPolicy p) throws IOException {
        try (KvStore s = KvStore.open(dir, opts(p))) {
            for (int i = 0; i < 500; i++) {
                s.put("k" + i, "v" + i);
            }
            for (int i = 0; i < 500; i += 3) {
                s.delete("k" + i);
            }
        }
        try (KvStore s = KvStore.open(dir, opts(p))) {
            for (int i = 0; i < 500; i++) {
                assertEquals(i % 3 == 0 ? null : "v" + i, s.getString("k" + i));
            }
            assertEquals(500 + 167, s.stats().lastSeq());
        }
    }

    @Test
    void reopenAfterTornTailKeepsEverythingBeforeIt() throws IOException {
        try (KvStore s = KvStore.open(dir)) {
            s.put("a", "1");
            s.put("b", "2");
        }
        Path wal = dir.resolve(KvStore.WAL_FILE);
        try (RandomAccessFile f = new RandomAccessFile(wal.toFile(), "rw")) {
            f.setLength(f.length() - 2);
        }
        try (KvStore s = KvStore.open(dir)) {
            assertEquals("1", s.getString("a"));
            assertNull(s.get("b"));
            assertTrue(s.lastRecovery().truncated());
            s.put("c", "3"); // seq numbers continue correctly after the repair
        }
        try (KvStore s = KvStore.open(dir)) {
            assertEquals("3", s.getString("c"));
            assertFalse(s.lastRecovery().truncated());
        }
    }

    @Test
    void compactionShrinksTheLogAndKeepsData() throws IOException {
        KvStore.Options o = new KvStore.Options().compactionThresholdBytes(4096);
        try (KvStore s = KvStore.open(dir, o)) {
            for (int i = 0; i < 2000; i++) {
                s.put("k" + (i % 50), "v" + i);
            }
            assertTrue(s.stats().compactions() > 0);
            assertTrue(Files.size(dir.resolve(KvStore.WAL_FILE)) < 4096 + 200);
        }
        try (KvStore s = KvStore.open(dir, o)) {
            assertEquals(50, s.size());
            for (int k = 0; k < 50; k++) {
                // the last write to key k was i = 1950 + k
                assertEquals("v" + (1950 + k), s.getString("k" + k));
            }
            assertTrue(s.recoveredFromSnapshotSeq() > 0);
            assertEquals(2000, s.stats().lastSeq());
        }
    }

    @Test
    void crashBetweenSnapshotAndLogSwapIsSafe() throws IOException {
        // Simulate a crash after the snapshot was renamed into place but before the log was
        // replaced: new snapshot + old (full) log. Recovery must not apply old records twice.
        Path wal = dir.resolve(KvStore.WAL_FILE);
        Path oldLog = dir.resolve("old-log-copy");
        try (KvStore s = KvStore.open(dir)) {
            s.put("x", "1");
            s.put("y", "1");
            s.delete("x");
            Files.copy(wal, oldLog);
            s.compact();
        }
        Files.move(oldLog, wal, StandardCopyOption.REPLACE_EXISTING);
        try (KvStore s = KvStore.open(dir)) {
            assertNull(s.get("x"), "a stale PUT x must not resurrect the deleted key");
            assertEquals("1", s.getString("y"));
            assertEquals(3, s.stats().lastSeq());
            s.put("z", "1");
            assertEquals(4, s.stats().lastSeq());
        }
        try (KvStore s = KvStore.open(dir)) {
            assertEquals("1", s.getString("z"));
        }
    }

    @Test
    void leftoverTempFilesFromAnInterruptedSnapshotAreIgnored() throws IOException {
        try (KvStore s = KvStore.open(dir)) {
            s.put("a", "1");
        }
        Files.write(dir.resolve(KvStore.SNAPSHOT_FILE + ".tmp"), new byte[] {1, 2, 3});
        Files.write(dir.resolve(KvStore.WAL_FILE + ".tmp"), new byte[] {4, 5});
        try (KvStore s = KvStore.open(dir)) {
            assertEquals("1", s.getString("a"));
        }
        assertFalse(Files.exists(dir.resolve(KvStore.SNAPSHOT_FILE + ".tmp")));
    }

    @Test
    void corruptSnapshotIsAnErrorNotSilentDataLoss() throws IOException {
        try (KvStore s = KvStore.open(dir)) {
            s.put("a", "1");
            s.compact();
        }
        Path snap = dir.resolve(KvStore.SNAPSHOT_FILE);
        byte[] b = Files.readAllBytes(snap);
        b[b.length / 2] ^= 1;
        Files.write(snap, b);
        assertThrows(CorruptLogException.class, () -> KvStore.open(dir));
    }

    @Test
    void groupCommitSharesFsyncsAcrossConcurrentWriters() throws Exception {
        int threads = 8;
        int each = 300;
        try (KvStore s = KvStore.open(dir, opts(FsyncPolicy.GROUP_COMMIT))) {
            List<Thread> ts = new ArrayList<>();
            ConcurrentHashMap<Integer, Throwable> errors = new ConcurrentHashMap<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                Thread th = new Thread(() -> {
                    try {
                        for (int i = 0; i < each; i++) {
                            s.put("t" + tid + "-" + i, "v" + i);
                            // read-your-writes: once put returns, the value is visible
                            assertEquals("v" + i, s.getString("t" + tid + "-" + i));
                        }
                    } catch (Throwable e) {
                        errors.put(tid, e);
                    }
                });
                ts.add(th);
                th.start();
            }
            for (Thread th : ts) {
                th.join();
            }
            assertTrue(errors.isEmpty(), () -> "writer failed: " + errors);
            KvStore.Stats st = s.stats();
            assertEquals(threads * each, st.writes());
            assertTrue(st.fsyncs() < st.writes(),
                    "expected fewer fsyncs than writes, got " + st.fsyncs() + " for " + st.writes());
            System.out.printf("group commit: %d writes, %d fsyncs (%.1f writes per fsync)%n",
                    st.writes(), st.fsyncs(), (double) st.writes() / st.fsyncs());
        }
        try (KvStore s = KvStore.open(dir)) {
            assertEquals(threads * each, s.size());
        }
    }

    @Test
    void perWriteDoesOneFsyncPerWrite() throws IOException {
        try (KvStore s = KvStore.open(dir, opts(FsyncPolicy.PER_WRITE))) {
            for (int i = 0; i < 50; i++) {
                s.put("k" + i, "v");
            }
            assertEquals(50, s.stats().fsyncs());
        }
    }

    @Test
    void closedStoreRejectsWrites() throws IOException {
        KvStore s = KvStore.open(dir);
        s.close();
        assertThrows(IllegalStateException.class, () -> s.put("a", "1"));
    }
}
