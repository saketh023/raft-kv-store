package kvwal.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

import kvwal.CorruptLogException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DiskStorageTest {
    @TempDir
    Path dir;

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, ("command " + index + " of term " + term).getBytes());
    }

    private static void fill(DiskStorage s, int from, int to, long term) throws IOException {
        for (int i = from; i <= to; i++) {
            s.append(entry(i, term));
        }
        s.sync();
    }

    /** Reopens and returns the log as "index@term" strings. */
    private List<String> reopened() throws IOException {
        List<String> out = new ArrayList<>();
        try (DiskStorage s = DiskStorage.open(dir)) {
            for (LogEntry e : s.recoveredEntries()) {
                assertArrayEquals(entry(e.index(), e.term()).command(), e.command());
                out.add(e.index() + "@" + e.term());
            }
        }
        return out;
    }

    @Test
    void everythingSurvivesReopen() throws IOException {
        try (DiskStorage s = DiskStorage.open(dir)) {
            s.saveVote(7, 3);
            fill(s, 1, 3, 7);
        }
        assertEquals(List.of("1@7", "2@7", "3@7"), reopened());
        try (DiskStorage s = DiskStorage.open(dir)) {
            assertEquals(7, s.term());
            assertEquals(3, s.votedFor());
            assertSame(RaftSnapshot.EMPTY, s.snapshot());
        }
    }

    @Test
    void truncatesAndContinuesAlsoAfterReopen() throws IOException {
        try (DiskStorage s = DiskStorage.open(dir)) {
            fill(s, 1, 5, 1);
            s.truncateFrom(4);
            fill(s, 4, 6, 2);
        }
        try (DiskStorage s = DiskStorage.open(dir)) { // offsets are now the recovered ones
            s.truncateFrom(6);
            fill(s, 6, 6, 3);
        }
        assertEquals(List.of("1@1", "2@1", "3@1", "4@2", "5@2", "6@3"), reopened());
    }

    @Test
    void snapshotReplacesThePrefix() throws IOException {
        try (DiskStorage s = DiskStorage.open(dir)) {
            fill(s, 1, 5, 1);
            s.saveSnapshot(new RaftSnapshot(3, 1, new byte[] {9}), List.of(entry(4, 1), entry(5, 1)));
            s.truncateFrom(5);
            fill(s, 5, 6, 2);
        }
        assertEquals(List.of("4@1", "5@2", "6@2"), reopened());
        try (DiskStorage s = DiskStorage.open(dir)) {
            assertEquals(3, s.snapshot().index());
            assertArrayEquals(new byte[] {9}, s.snapshot().data());
        }
    }

    /** Leaves a new snapshot next to the old, complete log. */
    private void crashBetweenSnapshotAndLog(RaftSnapshot snap) throws IOException {
        Path log = dir.resolve(DiskStorage.LOG_FILE);
        Path copy = dir.resolve("copy");
        try (DiskStorage s = DiskStorage.open(dir)) {
            fill(s, 1, 5, 1);
            Files.copy(log, copy);
            s.saveSnapshot(snap, List.of());
        }
        Files.move(copy, log, StandardCopyOption.REPLACE_EXISTING);
    }

    @Test
    void crashBetweenSnapshotAndLogKeepsMatchingEntries() throws IOException {
        crashBetweenSnapshotAndLog(new RaftSnapshot(3, 1, new byte[0]));
        assertEquals(List.of("4@1", "5@1"), reopened());
        assertEquals(List.of("4@1", "5@1"), reopened());
    }

    @Test
    void crashBetweenSnapshotAndLogDropsConflictingEntries() throws IOException {
        crashBetweenSnapshotAndLog(new RaftSnapshot(3, 2, new byte[0]));
        assertEquals(List.of(), reopened());
    }

    @Test
    void crashBetweenSnapshotAndLogWhenTheSnapshotIsAhead() throws IOException {
        crashBetweenSnapshotAndLog(new RaftSnapshot(50, 2, new byte[0]));
        try (DiskStorage s = DiskStorage.open(dir)) {
            fill(s, 51, 51, 2);
        }
        assertEquals(List.of("51@2"), reopened());
    }

    @Test
    void tornTailIsDropped() throws IOException {
        try (DiskStorage s = DiskStorage.open(dir)) {
            fill(s, 1, 3, 1);
        }
        try (RandomAccessFile f = new RandomAccessFile(dir.resolve(DiskStorage.LOG_FILE).toFile(), "rw")) {
            f.setLength(f.length() - 2);
        }
        assertEquals(List.of("1@1", "2@1"), reopened());
    }

    private String text(String file) throws IOException {
        return Files.readString(dir.resolve(file));
    }

    private static LogEntry put(long index, long term, String key, String value) {
        return new LogEntry(index, term, new KvCommand("client", index, key, value.getBytes()).encode());
    }

    /** The entry lines of the readable log. */
    private List<String> readableEntries() throws IOException {
        return text(ReadableFiles.LOG_FILE).lines().filter(l -> l.matches("\\d.*")).map(l -> l.replaceAll(" +", " "))
                .toList();
    }

    @Test
    void readableLogFollowsEveryChange() throws IOException {
        List<String> expected = List.of("1 1 (empty entry: marks the start of term 1)", "2 1 PUT \"user:1\" = \"Ada\"",
                "3 2 DELETE \"user:1\"");
        try (DiskStorage s = DiskStorage.open(dir)) {
            s.append(new LogEntry(1, 1, new byte[0]));
            s.append(put(2, 1, "user:1", "Ada"));
            s.append(put(3, 1, "lost", "x"));
            s.append(put(4, 1, "lost", "y"));
            s.truncateFrom(3);
            s.append(new LogEntry(3, 2, new KvCommand("client", 3, "user:1", null).encode()));
            s.sync();
            assertEquals(expected, readableEntries());
        }
        Files.delete(dir.resolve(ReadableFiles.LOG_FILE)); // rebuilt from the real log
        DiskStorage.open(dir).close();
        assertEquals(expected, readableEntries());
        assertFalse(Files.exists(dir.resolve(ReadableFiles.SNAPSHOT_FILE)));
    }

    @Test
    void readableSnapshotShowsTheCompactedData() throws IOException {
        KvStateMachine m = new KvStateMachine();
        m.apply(put(1, 1, "b", "2").command());
        m.apply(put(2, 1, "a", "1").command());
        try (DiskStorage s = DiskStorage.open(dir)) {
            s.append(put(1, 1, "b", "2"));
            s.append(put(2, 1, "a", "1"));
            s.append(put(3, 1, "c", "3"));
            s.saveSnapshot(new RaftSnapshot(2, 1, m.snapshot()), List.of(put(3, 1, "c", "3")));
        }
        assertEquals(List.of("3 1 PUT \"c\" = \"3\""), readableEntries());
        assertTrue(text(ReadableFiles.SNAPSHOT_FILE).endsWith("\n\"a\" = \"1\"\n\"b\" = \"2\"\n"));
    }

    @Test
    void damagedVoteFileFailsTheOpen() throws IOException {
        try (DiskStorage s = DiskStorage.open(dir)) {
            s.saveVote(7, 3);
        }
        Path vote = dir.resolve(DiskStorage.VOTE_FILE);
        byte[] b = Files.readAllBytes(vote);
        b[12] ^= 1;
        Files.write(vote, b);
        assertThrows(CorruptLogException.class, () -> DiskStorage.open(dir));
    }

    @Test
    void directoryCannotBeOpenedTwice() throws IOException {
        try (DiskStorage s = DiskStorage.open(dir)) {
            assertThrows(IOException.class, () -> DiskStorage.open(dir));
        }
        DiskStorage.open(dir).close();
    }
}
