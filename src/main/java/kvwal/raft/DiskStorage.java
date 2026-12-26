package kvwal.raft;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

import kvwal.CorruptLogException;
import kvwal.Fs;
import kvwal.Record;
import kvwal.RecordCodec;
import kvwal.RecoveryMode;
import kvwal.WriteAheadLog;

/**
 * {@link RaftStorage} on disk.
 *
 * <ul>
 *   <li>{@code raft.log}: a {@link WriteAheadLog}. Each entry is a PUT record with seq = Raft index,
 *       an empty key, and value = term:int64 followed by the command.
 *   <li>{@code raft.vote}: magic:int32 version:int32 term:int64 votedFor:int32 crc:int32
 *   <li>{@code raft.snapshot}: magic:int32 version:int32 index:int64 term:int64 data crc:int32
 *   <li>{@code raft.lock}: held while open, so two processes can't run the same node.
 * </ul>
 *
 * {@link ReadableFiles} keeps text copies of the log and snapshot next to them.
 *
 * <p>The vote and snapshot files are replaced atomically, so a bad checksum there is real damage and
 * fails the open.
 */
public final class DiskStorage implements RaftStorage {
    static final String LOG_FILE = "raft.log";
    static final String VOTE_FILE = "raft.vote";
    static final String SNAPSHOT_FILE = "raft.snapshot";
    private static final String LOCK_FILE = "raft.lock";

    private static final int VOTE_MAGIC = 0x4B565256;     // "KVRV"
    private static final int SNAPSHOT_MAGIC = 0x4B565253; // "KVRS"
    private static final int VERSION = 1;

    private final Path logPath;
    private final Path votePath;
    private final Path snapshotPath;
    private final FileChannel lockChannel;

    private ReadableFiles readable;
    private WriteAheadLog wal;
    /** Byte offset in the log file of each entry after the snapshot. */
    private final List<Long> offsets = new ArrayList<>();
    private List<LogEntry> recovered = new ArrayList<>();
    private long term;
    private int votedFor = NO_VOTE;
    private RaftSnapshot snapshot = RaftSnapshot.EMPTY;

    private DiskStorage(Path dir) throws IOException {
        Files.createDirectories(dir);
        logPath = dir.resolve(LOG_FILE);
        votePath = dir.resolve(VOTE_FILE);
        snapshotPath = dir.resolve(SNAPSHOT_FILE);
        lockChannel = FileChannel.open(dir.resolve(LOCK_FILE), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            lock(dir);
            loadVote();
            loadSnapshot();
            loadLog();
            readable = new ReadableFiles(dir);
            readable.reset(snapshot, recovered);
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    public static DiskStorage open(Path dir) throws IOException {
        return new DiskStorage(dir);
    }

    private void lock(Path dir) throws IOException {
        FileLock lock;
        try {
            lock = lockChannel.tryLock();
        } catch (OverlappingFileLockException e) {
            lock = null;
        }
        if (lock == null) {
            throw new IOException("another node is already using " + dir);
        }
    }

    // ------------------------------------------------------------- recovery

    private void loadVote() throws IOException {
        ByteBuffer b = readChecked(votePath, VOTE_MAGIC, 24);
        if (b != null) {
            term = b.getLong();
            votedFor = b.getInt();
        }
    }

    private void loadSnapshot() throws IOException {
        ByteBuffer b = readChecked(snapshotPath, SNAPSHOT_MAGIC, 28);
        if (b != null) {
            long index = b.getLong();
            long snapTerm = b.getLong();
            byte[] data = new byte[b.remaining()];
            b.get(data);
            snapshot = new RaftSnapshot(index, snapTerm, data);
        }
    }

    private void loadLog() throws IOException {
        List<LogEntry> all = new ArrayList<>();
        wal = WriteAheadLog.open(logPath, RecoveryMode.STRICT, r -> all.add(toEntry(r)));
        for (int i = 1; i < all.size(); i++) {
            if (all.get(i).index() != all.get(0).index() + i) {
                throw new CorruptLogException("raft log has a gap before index " + all.get(i).index(), -1);
            }
        }
        if (all.isEmpty()) {
            return;
        }
        long first = all.get(0).index();
        if (first > snapshot.index() + 1) {
            throw new CorruptLogException("raft log starts at " + first + " but the snapshot ends at "
                    + snapshot.index(), -1);
        }
        if (first == snapshot.index() + 1) {
            recovered = all;
            long pos = WriteAheadLog.FILE_HEADER_BYTES;
            for (LogEntry e : all) {
                offsets.add(pos);
                pos += frameBytes(e);
            }
            return;
        }
        // Crashed after replacing the snapshot but before replacing the log. Finish the job: entries
        // after the snapshot are kept only if the log agrees with the snapshot where it ends.
        long at = snapshot.index() - first;
        List<LogEntry> rest = new ArrayList<>();
        if (at < all.size() && all.get((int) at).term() == snapshot.term()) {
            rest.addAll(all.subList((int) at + 1, all.size()));
        }
        replaceLog(rest);
        recovered = rest;
    }

    @Override
    public long term() {
        return term;
    }

    @Override
    public int votedFor() {
        return votedFor;
    }

    @Override
    public RaftSnapshot snapshot() {
        return snapshot;
    }

    @Override
    public List<LogEntry> recoveredEntries() {
        List<LogEntry> r = recovered;
        recovered = List.of(); // the caller owns the log from here on; don't keep a second reference
        return r;
    }

    // ------------------------------------------------------------- mutations

    @Override
    public void saveVote(long newTerm, int newVote) throws IOException {
        writeChecked(votePath, VOTE_MAGIC, ByteBuffer.allocate(12).putLong(newTerm).putInt(newVote).array());
        term = newTerm;
        votedFor = newVote;
    }

    @Override
    public void append(LogEntry e) throws IOException {
        long expected = snapshot.index() + offsets.size() + 1;
        if (e.index() != expected) {
            throw new IllegalArgumentException("appending index " + e.index() + ", expected " + expected);
        }
        long pos = wal.size();
        wal.append(toRecord(e));
        offsets.add(pos);
        readable.append(e);
    }

    @Override
    public void truncateFrom(long index) throws IOException {
        int i = Math.toIntExact(index - snapshot.index() - 1);
        wal.truncateTo(offsets.get(i));
        offsets.subList(i, offsets.size()).clear();
        readable.truncateFrom(i);
    }

    @Override
    public void sync() throws IOException {
        wal.force();
        readable.flush();
    }

    @Override
    public void saveSnapshot(RaftSnapshot s, List<LogEntry> remaining) throws IOException {
        ByteBuffer head = ByteBuffer.allocate(16).putLong(s.index()).putLong(s.term());
        writeChecked(snapshotPath, SNAPSHOT_MAGIC, head.array(), s.data()); // step 1
        snapshot = s;
        replaceLog(remaining);                                              // step 2, redone by loadLog
        readable.reset(s, remaining);
    }

    private void replaceLog(List<LogEntry> entries) throws IOException {
        Path next = logPath.resolveSibling(LOG_FILE + ".new");
        WriteAheadLog.createEmpty(next);
        offsets.clear();
        try (WriteAheadLog w = WriteAheadLog.open(next, RecoveryMode.STRICT, r -> { })) {
            for (LogEntry e : entries) {
                offsets.add(w.size());
                w.append(toRecord(e));
            }
            w.force();
        }
        wal.close();
        Fs.atomicReplace(next, logPath);
        wal = WriteAheadLog.open(logPath, RecoveryMode.STRICT, r -> { });
    }

    @Override
    public void close() throws IOException {
        if (readable != null) {
            readable.close();
        }
        try {
            if (wal != null) {
                wal.close();
            }
        } finally {
            lockChannel.close(); // releases the lock
        }
    }

    // ------------------------------------------------------------- formats

    private static Record toRecord(LogEntry e) {
        byte[] value = ByteBuffer.allocate(8 + e.command().length).putLong(e.term()).put(e.command()).array();
        return Record.put(e.index(), "", value);
    }

    private static LogEntry toEntry(Record r) {
        if (r.value() == null || r.value().length < 8) {
            throw new IllegalStateException("not a raft log record: " + r);
        }
        ByteBuffer b = ByteBuffer.wrap(r.value());
        long entryTerm = b.getLong();
        byte[] command = new byte[b.remaining()];
        b.get(command);
        return new LogEntry(r.seq(), entryTerm, command);
    }

    private static long frameBytes(LogEntry e) {
        return RecordCodec.HEADER_BYTES + RecordCodec.MIN_PAYLOAD + 8L + e.command().length;
    }

    private static void writeChecked(Path path, int magic, byte[]... parts) throws IOException {
        byte[] head = ByteBuffer.allocate(8).putInt(magic).putInt(VERSION).array();
        CRC32 crc = new CRC32();
        Path tmp = Fs.tmpSibling(path);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            crc.update(head);
            writeFully(ch, ByteBuffer.wrap(head));
            for (byte[] part : parts) {
                crc.update(part);
                writeFully(ch, ByteBuffer.wrap(part));
            }
            writeFully(ch, ByteBuffer.allocate(4).putInt((int) crc.getValue()).flip());
            ch.force(true);
        }
        Fs.atomicReplace(tmp, path);
    }

    private static void writeFully(FileChannel ch, ByteBuffer b) throws IOException {
        while (b.hasRemaining()) {
            ch.write(b);
        }
    }

    /** Returns the verified body, or null if the file doesn't exist. */
    private static ByteBuffer readChecked(Path path, int magic, int minBytes) throws IOException {
        if (!Files.exists(path)) {
            return null;
        }
        byte[] buf = Files.readAllBytes(path);
        if (buf.length < minBytes) {
            throw new CorruptLogException(path.getFileName() + " is too short", 0);
        }
        CRC32 crc = new CRC32();
        crc.update(buf, 0, buf.length - 4);
        ByteBuffer b = ByteBuffer.wrap(buf);
        if (b.getInt(buf.length - 4) != (int) crc.getValue()) {
            throw new CorruptLogException(path.getFileName() + " checksum mismatch", -1);
        }
        if (b.getInt() != magic || b.getInt() != VERSION) {
            throw new CorruptLogException(path.getFileName() + " has the wrong magic or version", 0);
        }
        b.limit(buf.length - 4);
        return b;
    }
}
