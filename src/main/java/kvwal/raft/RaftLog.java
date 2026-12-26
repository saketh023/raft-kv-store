package kvwal.raft;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** The log as the algorithm sees it: entries after the snapshot, in memory, mirrored to storage. */
final class RaftLog {
    /** Rough per-entry cost beyond the command, for batching and compaction decisions. */
    private static final int ENTRY_OVERHEAD = 40;

    private final RaftStorage storage;
    private RaftSnapshot snapshot;
    private ArrayList<LogEntry> entries;
    private long bytes;
    private boolean dirty;

    RaftLog(RaftStorage storage) {
        this.storage = storage;
        this.snapshot = storage.snapshot();
        this.entries = new ArrayList<>(storage.recoveredEntries());
        this.bytes = sizeOf(entries);
    }

    RaftSnapshot snapshot() {
        return snapshot;
    }

    long lastIndex() {
        return snapshot.index() + entries.size();
    }

    long lastTerm() {
        return termAt(lastIndex());
    }

    /** Approximate size of the entries held since the snapshot. */
    long bytes() {
        return bytes;
    }

    /** Term of the entry at {@code index}, which must be in [snapshot.index, lastIndex]. */
    long termAt(long index) {
        return index == snapshot.index() ? snapshot.term() : entry(index).term();
    }

    private LogEntry entry(long index) {
        return entries.get(Math.toIntExact(index - snapshot.index() - 1));
    }

    void append(LogEntry e) throws IOException {
        storage.append(e);
        entries.add(e);
        bytes += ENTRY_OVERHEAD + e.command().length;
        dirty = true;
    }

    void truncateFrom(long index) throws IOException {
        storage.truncateFrom(index);
        entries.subList(Math.toIntExact(index - snapshot.index() - 1), entries.size()).clear();
        bytes = sizeOf(entries);
    }

    /** Makes every appended entry durable. Returns whether there was anything to do. */
    boolean sync() throws IOException {
        if (!dirty) {
            return false;
        }
        storage.sync();
        dirty = false;
        return true;
    }

    /** Entries from {@code from} on, stopping once {@code maxBytes} is reached (at least one if any). */
    List<LogEntry> batch(long from, long maxBytes) {
        List<LogEntry> out = new ArrayList<>();
        long size = 0;
        for (long i = from; i <= lastIndex() && size < maxBytes; i++) {
            LogEntry e = entry(i);
            out.add(e);
            size += ENTRY_OVERHEAD + e.command().length;
        }
        return out;
    }

    /** Entries in [from, to]. */
    List<LogEntry> range(long from, long to) {
        int base = Math.toIntExact(from - snapshot.index() - 1);
        return new ArrayList<>(entries.subList(base, base + Math.toIntExact(to - from + 1)));
    }

    /** Adopts a newer snapshot, keeping later entries only if this log contains its last entry. */
    void adopt(RaftSnapshot s) throws IOException {
        ArrayList<LogEntry> rest = new ArrayList<>();
        if (s.index() <= lastIndex() && termAt(s.index()) == s.term()) {
            rest.addAll(range(s.index() + 1, lastIndex()));
        }
        storage.saveSnapshot(s, rest);
        snapshot = s;
        entries = rest;
        bytes = sizeOf(rest);
        dirty = false;
    }

    private static long sizeOf(List<LogEntry> list) {
        long n = 0;
        for (LogEntry e : list) {
            n += ENTRY_OVERHEAD + e.command().length;
        }
        return n;
    }
}
