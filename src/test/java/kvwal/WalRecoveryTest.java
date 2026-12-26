package kvwal;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalRecoveryTest {
    @TempDir
    Path dir;

    private Path log() {
        return dir.resolve("wal.log");
    }

    /** Writes n records and returns the file offset at which each record starts. */
    private long[] writeRecords(int n) throws IOException {
        long[] starts = new long[n + 1];
        try (WriteAheadLog wal = WriteAheadLog.open(log(), RecoveryMode.STRICT, r -> fail("log should be empty"))) {
            starts[0] = wal.size();
            for (int i = 0; i < n; i++) {
                starts[i + 1] = wal.append(Record.put(i + 1, "key" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8)));
            }
            wal.force();
        }
        return starts;
    }

    private List<Record> replay(RecoveryMode mode) throws IOException {
        List<Record> out = new ArrayList<>();
        try (WriteAheadLog wal = WriteAheadLog.open(log(), mode, out::add)) {
            lastReport = wal.recovery();
        }
        return out;
    }

    private WriteAheadLog.RecoveryReport lastReport;

    private void flipByte(long offset) throws IOException {
        try (RandomAccessFile f = new RandomAccessFile(log().toFile(), "rw")) {
            f.seek(offset);
            int b = f.read();
            f.seek(offset);
            f.write(b ^ 0x5A);
        }
    }

    private void truncateTo(long size) throws IOException {
        try (RandomAccessFile f = new RandomAccessFile(log().toFile(), "rw")) {
            f.setLength(size);
        }
    }

    @Test
    void cleanLogReplaysEverythingInOrder() throws IOException {
        writeRecords(100);
        List<Record> got = replay(RecoveryMode.STRICT);
        assertEquals(100, got.size());
        for (int i = 0; i < 100; i++) {
            assertEquals(i + 1, got.get(i).seq());
        }
        assertFalse(lastReport.truncated());
    }

    @Test
    void newLogHasOnlyAHeader() throws IOException {
        assertTrue(replay(RecoveryMode.STRICT).isEmpty());
        assertEquals(WriteAheadLog.FILE_HEADER_BYTES, Files.size(log()));
    }

    @Test
    void truncatedLastRecordIsDroppedAtEveryCutPoint() throws IOException {
        long[] starts = writeRecords(10);
        long lastStart = starts[9];
        long fullSize = starts[10];
        for (long cut = lastStart + 1; cut < fullSize; cut++) {
            Files.delete(log());
            writeRecords(10);
            truncateTo(cut);
            List<Record> got = replay(RecoveryMode.STRICT);
            assertEquals(9, got.size(), "cut at " + cut);
            assertTrue(lastReport.truncated());
            assertEquals(lastStart, Files.size(log()), "torn bytes must be removed from the file");
        }
    }

    @Test
    void appendsAfterRepairSurviveTheNextRecovery() throws IOException {
        long[] starts = writeRecords(5);
        truncateTo(starts[5] - 3);
        try (WriteAheadLog wal = WriteAheadLog.open(log(), RecoveryMode.STRICT, r -> { })) {
            wal.append(Record.put(5, "new", "after-repair".getBytes(StandardCharsets.UTF_8)));
            wal.force();
        }
        List<Record> got = replay(RecoveryMode.STRICT);
        assertEquals(5, got.size());
        assertEquals("new", got.get(4).key());
        assertFalse(lastReport.truncated());
    }

    @Test
    void flippedByteInLastRecordIsTreatedAsADamagedTail() throws IOException {
        long[] starts = writeRecords(10);
        for (long off = starts[9]; off < starts[10]; off++) {
            Files.delete(log());
            writeRecords(10);
            flipByte(off);
            List<Record> got = replay(RecoveryMode.STRICT);
            assertEquals(9, got.size(), "flip at " + off);
            assertEquals(starts[9], Files.size(log()));
        }
    }

    @Test
    void flippedByteMidLogFailsInStrictMode() throws IOException {
        long[] starts = writeRecords(10);
        flipByte(starts[4] + 12); // inside record 5's payload; records 6..10 are intact
        CorruptLogException e = assertThrows(CorruptLogException.class, () -> replay(RecoveryMode.STRICT));
        assertEquals(starts[4], e.offset());
        assertEquals(starts[10], Files.size(log()), "strict mode must not modify the file");
    }

    @Test
    void flippedByteMidLogKeepsValidPrefixInTruncateMode() throws IOException {
        long[] starts = writeRecords(10);
        flipByte(starts[4] + 12);
        List<Record> got = replay(RecoveryMode.TRUNCATE_AT_FIRST_ERROR);
        assertEquals(4, got.size());
        assertEquals(starts[4], Files.size(log()));
        assertTrue(lastReport.truncationReason().contains("dropped valid records"));
    }

    @Test
    void zeroFilledTailIsTruncated() throws IOException {
        long[] starts = writeRecords(3);
        try (RandomAccessFile f = new RandomAccessFile(log().toFile(), "rw")) {
            f.setLength(starts[3] + 4096); // extends with zeros, like a preallocated or unflushed block
        }
        assertEquals(3, replay(RecoveryMode.STRICT).size());
        assertEquals(starts[3], Files.size(log()));
    }

    @Test
    void sequenceGoingBackwardsEndsTheLog() throws IOException {
        writeRecords(3);
        try (WriteAheadLog wal = WriteAheadLog.open(log(), RecoveryMode.STRICT, r -> { })) {
            wal.append(Record.put(2, "dup", new byte[0])); // stale seq, e.g. a replayed old frame
            wal.force();
        }
        assertEquals(3, replay(RecoveryMode.STRICT).size());
        assertTrue(lastReport.truncationReason().contains("backwards"));
    }

    @Test
    void badHeaderIsRejected() throws IOException {
        writeRecords(1);
        flipByte(0);
        assertThrows(CorruptLogException.class, () -> replay(RecoveryMode.TRUNCATE_AT_FIRST_ERROR));
    }
}
