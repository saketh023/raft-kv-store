package kvwal.raft;

import java.io.IOException;
import java.util.List;

/**
 * What a Raft node must not forget across a crash: its term and vote, its log, and its snapshot.
 * Only {@link #append} may be buffered; every other mutation is durable when it returns.
 */
public interface RaftStorage extends AutoCloseable {
    int NO_VOTE = -1;

    long term();

    /** Who this node voted for in {@link #term()}, or {@link #NO_VOTE}. */
    int votedFor();

    /** The latest snapshot, or {@link RaftSnapshot#EMPTY}. */
    RaftSnapshot snapshot();

    /** The log as recovered at open: contiguous, starting right after the snapshot. */
    List<LogEntry> recoveredEntries();

    void saveVote(long term, int votedFor) throws IOException;

    /** Appends an entry directly after the current last one. Durable only after {@link #sync}. */
    void append(LogEntry entry) throws IOException;

    /** Removes the entry at {@code index} and everything after it. */
    void truncateFrom(long index) throws IOException;

    void sync() throws IOException;

    /** Replaces the snapshot, and the log with {@code remaining} (the entries after the snapshot). */
    void saveSnapshot(RaftSnapshot snapshot, List<LogEntry> remaining) throws IOException;

    @Override
    void close() throws IOException;
}
