package kvwal.raft;

import java.util.ArrayList;
import java.util.List;

/** Storage that outlives a simulated crash, which discards whatever was not synced. */
final class MemoryStorage implements RaftStorage {
    private long term;
    private int votedFor = NO_VOTE;
    private RaftSnapshot snapshot = RaftSnapshot.EMPTY;
    private final List<LogEntry> entries = new ArrayList<>();
    private int synced;

    void crash() {
        entries.subList(synced, entries.size()).clear();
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
        return List.copyOf(entries);
    }

    @Override
    public void saveVote(long t, int v) {
        term = t;
        votedFor = v;
    }

    @Override
    public void append(LogEntry e) {
        if (e.index() != snapshot.index() + entries.size() + 1) {
            throw new IllegalStateException("gap before " + e);
        }
        if (e.term() > term) {
            throw new IllegalStateException(e + " logged before its term was saved, at " + term);
        }
        entries.add(e);
    }

    @Override
    public void truncateFrom(long index) {
        entries.subList((int) (index - snapshot.index() - 1), entries.size()).clear();
        synced = entries.size();
    }

    @Override
    public void sync() {
        synced = entries.size();
    }

    @Override
    public void saveSnapshot(RaftSnapshot s, List<LogEntry> remaining) {
        snapshot = s;
        List<LogEntry> copy = List.copyOf(remaining);
        entries.clear();
        entries.addAll(copy);
        synced = entries.size();
    }

    @Override
    public void close() {
    }
}
