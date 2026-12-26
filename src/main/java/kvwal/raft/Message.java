package kvwal.raft;

import java.util.List;

/**
 * Everything Raft nodes say to each other. {@code term} is always the sender's current term.
 * Messages may be lost, duplicated, delayed or reordered without affecting safety.
 */
public sealed interface Message {
    int from();

    int to();

    long term();

    /**
     * Asks for a vote. With {@code pre} set it only asks whether a vote would be granted, for
     * {@code term + 1}; nobody changes state, so a node that can't win doesn't disturb the cluster.
     */
    record VoteRequest(int from, int to, long term, boolean pre, long lastLogIndex, long lastLogTerm)
            implements Message {
    }

    record VoteResponse(int from, int to, long term, boolean pre, boolean granted) implements Message {
    }

    /**
     * Replicates {@code entries}, which directly follow {@code prevIndex}. Empty for a heartbeat.
     * {@code round} is echoed in the response; it tells the leader which broadcast was answered.
     */
    record AppendRequest(int from, int to, long term, long prevIndex, long prevTerm, List<LogEntry> entries,
            long leaderCommit, long round) implements Message {
    }

    /** Sent instead of entries when the leader has already compacted what the follower needs. */
    record SnapshotRequest(int from, int to, long term, RaftSnapshot snapshot, long round) implements Message {
    }

    /**
     * Answers an append or a snapshot. On success {@code index} is the last index known to match
     * the leader; on failure it is where the leader should retry from.
     */
    record AppendResponse(int from, int to, long term, boolean success, long index, long round)
            implements Message {
    }
}
