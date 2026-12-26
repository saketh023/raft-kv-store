package kvwal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * An in-memory key-value map made durable by a write-ahead log.
 *
 * <p>Write path: assign the next sequence number, append the record to the log, make it durable
 * according to the {@link FsyncPolicy}, apply it to the map, then return. A write is never visible
 * to readers before it is durable, and records are applied to the map in log order.
 *
 * <p>Read path: a lock-free lookup in a {@link ConcurrentHashMap}.
 *
 * <p>Compaction: when the log passes {@link Options#compactionThresholdBytes}, the map is written
 * to a snapshot (temp file, fsync, atomic rename) and the log is replaced with an empty one. The
 * snapshot records the last sequence number it covers, so a crash between the two steps is safe:
 * recovery skips log records the snapshot already contains.
 *
 * <p>Files in the data directory: {@code wal.log}, {@code snapshot.dat}, and transient {@code *.tmp}.
 */
public final class KvStore implements AutoCloseable {

    public static final class Options {
        private FsyncPolicy fsync = FsyncPolicy.PER_WRITE;
        private RecoveryMode recovery = RecoveryMode.STRICT;
        private long compactionThresholdBytes = 64L * 1024 * 1024;

        public Options fsync(FsyncPolicy p) {
            this.fsync = Objects.requireNonNull(p);
            return this;
        }

        public Options recovery(RecoveryMode m) {
            this.recovery = Objects.requireNonNull(m);
            return this;
        }

        /** Log size that triggers a snapshot. Use Long.MAX_VALUE to disable automatic compaction. */
        public Options compactionThresholdBytes(long bytes) {
            if (bytes <= WriteAheadLog.FILE_HEADER_BYTES) {
                throw new IllegalArgumentException("threshold too small");
            }
            this.compactionThresholdBytes = bytes;
            return this;
        }

        public FsyncPolicy fsync() {
            return fsync;
        }
    }

    /** Counters, mostly for tests and benchmarks. */
    public record Stats(long writes, long fsyncs, long compactions, long walBytes, long lastSeq) {
    }

    private record Pending(Record record, long endPos) {
    }

    static final String WAL_FILE = "wal.log";
    static final String SNAPSHOT_FILE = "snapshot.dat";

    private final Path walPath;
    private final Path snapshotPath;
    private final Options opts;
    private final ConcurrentHashMap<String, byte[]> map = new ConcurrentHashMap<>();
    private final WriteAheadLog.RecoveryReport recovery;
    private final long recoveredFromSnapshotSeq;

    // Everything below is guarded by lock.
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition syncDone = lock.newCondition();
    private final ArrayDeque<Pending> pending = new ArrayDeque<>();
    private WriteAheadLog wal;
    private long lastSeq;
    private long durablePos;   // every byte of the current log below this is durable (or acknowledged, for NONE)
    private boolean syncing;   // a GROUP_COMMIT leader is inside fsync with the lock released
    private boolean closed;
    private IOException failure;
    private long writes;
    private long fsyncs;
    private long compactions;

    private KvStore(Path dir, Options opts) throws IOException {
        this.opts = opts;
        Files.createDirectories(dir);
        this.walPath = dir.resolve(WAL_FILE);
        this.snapshotPath = dir.resolve(SNAPSHOT_FILE);
        // A temp file is only ever an unfinished snapshot or log rotation; the real files are intact.
        Files.deleteIfExists(Fs.tmpSibling(walPath));
        Files.deleteIfExists(Fs.tmpSibling(snapshotPath));

        Snapshot.Loaded snap = Snapshot.read(snapshotPath);
        long snapSeq = 0;
        if (snap != null) {
            map.putAll(snap.entries());
            snapSeq = snap.lastSeq();
        }
        this.recoveredFromSnapshotSeq = snapSeq;
        this.lastSeq = snapSeq;
        final long coveredBySnapshot = snapSeq;
        this.wal = WriteAheadLog.open(walPath, opts.recovery, r -> {
            if (r.seq() > coveredBySnapshot) {
                apply(r);
                lastSeq = r.seq();
            }
        });
        this.recovery = wal.recovery();
        this.durablePos = wal.size();
    }

    public static KvStore open(Path dir) throws IOException {
        return new KvStore(dir, new Options());
    }

    public static KvStore open(Path dir, Options opts) throws IOException {
        return new KvStore(dir, opts);
    }

    // ---------------------------------------------------------------- reads

    /** Returns a copy of the value, or null if absent. */
    public byte[] get(String key) {
        Objects.requireNonNull(key, "key");
        byte[] v = map.get(key);
        return v == null ? null : v.clone();
    }

    public String getString(String key) {
        byte[] v = map.get(Objects.requireNonNull(key, "key"));
        return v == null ? null : new String(v, StandardCharsets.UTF_8);
    }

    public int size() {
        return map.size();
    }

    public Set<String> keys() {
        return Set.copyOf(map.keySet());
    }

    // ---------------------------------------------------------------- writes

    /** Returns once the write is durable (per the fsync policy) and visible. */
    public void put(String key, byte[] value) throws IOException {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        write(Op.PUT, key, value.clone());
    }

    public void put(String key, String value) throws IOException {
        put(key, value.getBytes(StandardCharsets.UTF_8));
    }

    /** Deleting a missing key is allowed and still logged (it is idempotent). */
    public void delete(String key) throws IOException {
        Objects.requireNonNull(key, "key");
        write(Op.DELETE, key, null);
    }

    private void write(Op op, String key, byte[] value) throws IOException {
        lock.lock();
        try {
            ensureUsable();
            Record r = new Record(op, lastSeq + 1, key, value);
            long end;
            try {
                end = wal.append(r);
            } catch (IOException e) {
                throw fail(e);
            }
            lastSeq = r.seq();
            pending.addLast(new Pending(r, end));
            switch (opts.fsync) {
                case NONE -> markDurable(end);
                case PER_WRITE -> {
                    forceLog();
                    markDurable(end);
                }
                case GROUP_COMMIT -> awaitDurable(end);
            }
            writes++;
            if (wal.size() >= opts.compactionThresholdBytes && !syncing && pending.isEmpty()) {
                compactLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Leader/follower group commit. The first writer that finds no fsync in progress becomes the
     * leader: it notes how far the log has been written, releases the lock, fsyncs, and on return
     * marks everything up to that point durable. Writers that append meanwhile wait; if the
     * leader's fsync covered their record they are done, otherwise one of them leads the next round.
     */
    private void awaitDurable(long end) throws IOException {
        while (durablePos < end) {
            ensureUsable();
            if (syncing) {
                syncDone.awaitUninterruptibly();
                continue;
            }
            syncing = true;
            long target = wal.size();
            IOException err = null;
            lock.unlock();
            try {
                wal.force();
            } catch (IOException e) {
                err = e;
            } finally {
                lock.lock();
                syncing = false;
            }
            if (err != null) {
                syncDone.signalAll();
                throw fail(err);
            }
            fsyncs++;
            markDurable(target);
            syncDone.signalAll();
        }
    }

    private void forceLog() throws IOException {
        try {
            wal.force();
            fsyncs++;
        } catch (IOException e) {
            throw fail(e);
        }
    }

    /** Applies, in log order, every pending record that is now durable. */
    private void markDurable(long pos) {
        durablePos = Math.max(durablePos, pos);
        while (!pending.isEmpty() && pending.peekFirst().endPos() <= durablePos) {
            apply(pending.pollFirst().record());
        }
    }

    private void apply(Record r) {
        if (r.op() == Op.PUT) {
            map.put(r.key(), r.value());
        } else {
            map.remove(r.key());
        }
    }

    /**
     * After a failed write or fsync the state of the file is unknown (Linux may even drop the dirty
     * pages and report success on a retry), so the store refuses all further writes. Reopening runs
     * recovery from what is actually on disk.
     */
    private IOException fail(IOException e) {
        if (failure == null) {
            failure = e;
        }
        return e;
    }

    private void ensureUsable() throws IOException {
        if (closed) {
            throw new IllegalStateException("store is closed");
        }
        if (failure != null) {
            throw new IOException("store failed earlier and must be reopened", failure);
        }
    }

    // ---------------------------------------------------------------- compaction

    /** Snapshots the map and starts a fresh log, regardless of the threshold. */
    public void compact() throws IOException {
        lock.lock();
        try {
            ensureUsable();
            while (syncing || !pending.isEmpty()) {
                syncDone.awaitUninterruptibly();
                ensureUsable();
            }
            compactLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Requires the lock, no fsync in flight and nothing pending, so the map holds exactly the
     * records up to lastSeq. Writers are blocked for the duration (a deliberate simplification).
     */
    private void compactLocked() throws IOException {
        try {
            Snapshot.write(snapshotPath, lastSeq, map);   // step 1: durable snapshot covering lastSeq
            wal.close();
            WriteAheadLog.createEmpty(walPath);            // step 2: atomically swap in an empty log
            wal = WriteAheadLog.open(walPath, opts.recovery, r -> {
                throw new IllegalStateException("fresh log should be empty");
            });
            durablePos = wal.size();
            compactions++;
        } catch (IOException e) {
            throw fail(e);
        }
    }

    // ---------------------------------------------------------------- misc

    public WriteAheadLog.RecoveryReport lastRecovery() {
        return recovery;
    }

    /** Sequence number covered by the snapshot loaded at open (0 if none). */
    public long recoveredFromSnapshotSeq() {
        return recoveredFromSnapshotSeq;
    }

    public Stats stats() {
        lock.lock();
        try {
            return new Stats(writes, fsyncs, compactions, wal.size(), lastSeq);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            while (syncing) {
                syncDone.awaitUninterruptibly();
            }
            closed = true;
            try {
                if (failure == null) {
                    wal.force(); // matters for FsyncPolicy.NONE
                }
            } finally {
                wal.close();
            }
        } finally {
            lock.unlock();
        }
    }
}
