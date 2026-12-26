package kvwal.raft;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import kvwal.raft.EventLog.Stage;
import kvwal.raft.Message.AppendRequest;
import kvwal.raft.Message.AppendResponse;
import kvwal.raft.Message.SnapshotRequest;
import kvwal.raft.Message.VoteRequest;
import kvwal.raft.Message.VoteResponse;

/**
 * The Raft algorithm for one node, as a deterministic state machine: no threads, clocks or sockets.
 * The caller feeds in events ({@link #tick}, {@link #receive}, {@link #propose},
 * {@link #requestRead}) and then calls {@link #drain}, which makes the resulting state durable and
 * only then hands back what to send, apply and answer. Handling many events per drain gives group
 * commit: they share one fsync.
 *
 * <p>Implements leader election with pre-vote, log replication with pipelining, snapshots, a leader
 * that steps down when it loses contact with a majority, and linearizable reads that don't write to
 * the log (ReadIndex). Cluster membership is fixed.
 *
 * <p>Not thread-safe. If any method throws IOException, durable state is unknown: discard the object.
 */
public final class RaftCore {
    public enum Role { FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER }

    public static final int NO_LEADER = -1;

    /**
     * @param members       ids of all nodes including this one; must be the same everywhere
     * @param electionTicks a follower that hears nothing for a random time in
     *                      [electionTicks, 2 * electionTicks) starts an election
     */
    public record Config(int id, Set<Integer> members, int electionTicks, int heartbeatTicks,
            int maxBatchBytes, int maxInflightEntries) {
        public Config {
            // Sorted: Set.copyOf iterates in a different order in every JVM, so runs would not replay.
            members = Collections.unmodifiableSet(new TreeSet<>(members));
            if (!members.contains(id)) {
                throw new IllegalArgumentException("node " + id + " is not in the member list " + members);
            }
            if (members.stream().anyMatch(m -> m < 0)) {
                throw new IllegalArgumentException("node ids must not be negative");
            }
            if (heartbeatTicks < 1 || electionTicks <= heartbeatTicks) {
                throw new IllegalArgumentException("need 1 <= heartbeatTicks < electionTicks");
            }
        }

        public static Config defaults(int id, Set<Integer> members) {
            return new Config(id, members, 10, 2, 1024 * 1024, 4096);
        }
    }

    /**
     * What the caller must do after a drain, in this order: restore {@code snapshot} if not null,
     * apply {@code committed}, then answer {@code readyReads} from the state machine.
     * {@code messages} can go out at any point; losing some is fine.
     */
    public record Output(List<Message> messages, RaftSnapshot snapshot, List<LogEntry> committed,
            List<Long> readyReads, List<Long> failedReads) {
    }

    /** Leader's view of one follower. */
    private static final class Peer {
        final int id;
        long next;            // next index to send
        long match;           // highest index known to be on the follower
        boolean probing = true;  // match point unknown: send one batch at a time
        boolean probeSent;
        int snapshotWait;     // ticks until an unanswered snapshot is sent again
        long ackedRound;
        long announced;       // highest index we logged sending; repeats are not news
        boolean active;       // heard from since the last quorum check

        Peer(int id, long next) {
            this.id = id;
            this.next = next;
        }
    }

    /** round == 0 until a leadership-confirming broadcast was assigned to it. */
    private static final class PendingRead {
        final long id;
        long round;

        PendingRead(long id) {
            this.id = id;
        }
    }

    private final Config cfg;
    private final int id;
    private final int majority;
    private final RaftStorage storage;
    private final RaftLog log;
    private final Random random;
    private final EventLog events;

    private long term;
    private int votedFor;
    private boolean voteDirty;

    private Role role = Role.FOLLOWER;
    private int leaderId = NO_LEADER;
    private long commitIndex;
    private long appliedIndex; // handed to the caller for applying
    private int elapsed;       // ticks since leader contact, a granted vote, or our own last attempt
    private int electionTimeout;
    private int failedAttempts; // elections tried since there last was a leader
    private final Set<Integer> votes = new HashSet<>();

    // Leader only.
    private final Map<Integer, Peer> peers = new TreeMap<>();
    private long termStartIndex;
    private long round;
    private int heartbeatElapsed;
    private int quorumElapsed;
    private boolean heartbeatDue;

    private final List<PendingRead> reads = new ArrayList<>();
    private List<Long> failedReads = new ArrayList<>();
    private List<Message> outbox = new ArrayList<>();
    private RaftSnapshot toRestore;

    public RaftCore(Config cfg, RaftStorage storage, Random random) {
        this(cfg, storage, random, EventLog.NONE);
    }

    RaftCore(Config cfg, RaftStorage storage, Random random, EventLog events) {
        this.events = events;
        this.cfg = cfg;
        this.id = cfg.id();
        this.majority = cfg.members().size() / 2 + 1;
        this.storage = storage;
        this.random = random;
        this.term = storage.term();
        this.votedFor = storage.votedFor();
        this.log = new RaftLog(storage);
        this.commitIndex = log.snapshot().index();
        this.appliedIndex = commitIndex;
        if (commitIndex > 0) {
            toRestore = log.snapshot();
        }
        resetElectionTimer();
    }

    // ------------------------------------------------------------- events

    /** Advances logical time by one step. */
    public void tick() throws IOException {
        if (role != Role.LEADER) {
            if (++elapsed >= electionTimeout) {
                startPreVote();
            }
            return;
        }
        for (Peer p : peers.values()) {
            if (p.snapshotWait > 0) {
                p.snapshotWait--;
            }
        }
        if (++heartbeatElapsed >= cfg.heartbeatTicks()) {
            heartbeatDue = true;
        }
        if (++quorumElapsed >= cfg.electionTicks()) {
            quorumElapsed = 0;
            int alive = 1;
            for (Peer p : peers.values()) {
                if (p.active) {
                    alive++;
                }
                p.active = false;
            }
            if (alive < majority) {
                // Probably on the wrong side of a partition. Stop accepting work that can't commit.
                int reached = alive;
                events.info(Stage.ELECTION, () -> "no longer leader: only " + reached + " of "
                        + cfg.members().size() + " nodes reachable, need " + majority);
                becomeFollower(term, NO_LEADER);
            }
        }
    }

    public void receive(Message m) throws IOException {
        if (m.to() != id || m.from() == id || !cfg.members().contains(m.from())) {
            return;
        }
        if (m.term() > term) {
            events.log(role == Role.LEADER, Stage.ELECTION, () -> "node " + m.from() + " is already in term "
                    + m.term() + (role == Role.LEADER ? ": no longer leader of term " + term : ", moving on from " + term));
            becomeFollower(m.term(), NO_LEADER);
        }
        if (m.term() < term) {
            // Stale sender. Answer requests so it learns the current term; ignore old responses.
            if (m instanceof VoteRequest v) {
                outbox.add(new VoteResponse(id, m.from(), term, v.pre(), false));
            } else if (m instanceof AppendRequest || m instanceof SnapshotRequest) {
                outbox.add(new AppendResponse(id, m.from(), term, false, 0, 0));
            }
            return;
        }
        if (m instanceof VoteRequest v) {
            onVoteRequest(v);
        } else if (m instanceof VoteResponse v) {
            onVoteResponse(v);
        } else if (m instanceof AppendRequest a) {
            onAppendRequest(a);
        } else if (m instanceof SnapshotRequest s) {
            onSnapshotRequest(s);
        } else if (m instanceof AppendResponse a) {
            onAppendResponse(a);
        }
    }

    /**
     * Adds a command to the log if this node is the leader. Returns its index, or -1. The command
     * took effect once an entry with this index <em>and the current term</em> is committed.
     */
    public long propose(byte[] command) throws IOException {
        if (role != Role.LEADER) {
            return -1;
        }
        if (command.length == 0) {
            throw new IllegalArgumentException("empty commands are reserved for no-ops");
        }
        return appendLocal(command);
    }

    /**
     * Registers a linearizable read if this node is the leader. A later {@link Output} lists
     * {@code readId} as ready (the state machine then reflects every write acknowledged before
     * this call) or failed (leadership was lost).
     */
    public boolean requestRead(long readId) {
        if (role != Role.LEADER) {
            return false;
        }
        reads.add(new PendingRead(readId));
        return true;
    }

    /** Replaces the log up to {@code index}, already applied, with a snapshot of the state there. */
    public void compact(long index, byte[] state) throws IOException {
        if (index <= log.snapshot().index() || index > appliedIndex) {
            throw new IllegalArgumentException("cannot compact to " + index + ", applied " + appliedIndex);
        }
        persistVote();
        log.adopt(new RaftSnapshot(index, log.termAt(index), state));
    }

    /** Makes everything so far durable, then releases the consequences. */
    public Output drain() throws IOException {
        persistVote();
        if (log.sync()) {
            events.info(Stage.STORE, () -> "log is safely on disk up to entry " + log.lastIndex());
        }
        // Nothing below changes durable state.
        if (role == Role.LEADER) {
            advanceCommit();
            startReads();
            if (heartbeatDue) {
                heartbeatElapsed = 0;
            }
            for (Peer p : peers.values()) {
                sendTo(p, heartbeatDue);
            }
            heartbeatDue = false;
        }
        List<Long> ready = finishReads();
        List<LogEntry> committed = log.range(appliedIndex + 1, commitIndex);
        appliedIndex = commitIndex;
        Output out = new Output(outbox, toRestore, committed, ready, failedReads);
        outbox = new ArrayList<>();
        failedReads = new ArrayList<>();
        toRestore = null;
        return out;
    }

    // ------------------------------------------------------------- elections

    private void startPreVote() throws IOException {
        int lost = leaderId;
        events.log(failedAttempts++ == 0, Stage.ELECTION, () ->
                (lost == NO_LEADER ? "there is no leader" : "lost contact with leader node " + lost)
                + ": asking the others if they would vote for me (still term " + term + ")");
        role = Role.PRE_CANDIDATE;
        leaderId = NO_LEADER;
        campaign(true);
    }

    private void startElection() throws IOException {
        role = Role.CANDIDATE;
        term++;
        votedFor = id;
        voteDirty = true;
        events.info(Stage.ELECTION, () -> "a majority would: I am a candidate for term " + term
                + ", voting for myself and asking for votes");
        campaign(false);
    }

    private void campaign(boolean pre) throws IOException {
        resetElectionTimer();
        votes.clear();
        for (int m : cfg.members()) {
            if (m != id) {
                outbox.add(new VoteRequest(id, m, term, pre, log.lastIndex(), log.lastTerm()));
            }
        }
        addVote(id, pre);
    }

    private void addVote(int from, boolean pre) throws IOException {
        votes.add(from);
        if (votes.size() >= majority) {
            if (pre) {
                startElection();
            } else {
                becomeLeader();
            }
        }
    }

    private void onVoteRequest(VoteRequest v) {
        boolean upToDate = v.lastLogTerm() > log.lastTerm()
                || (v.lastLogTerm() == log.lastTerm() && v.lastLogIndex() >= log.lastIndex());
        boolean grant;
        if (v.pre()) {
            boolean leaderAlive = role == Role.LEADER
                    || (leaderId != NO_LEADER && elapsed < cfg.electionTicks());
            grant = upToDate && !leaderAlive;
        } else {
            grant = upToDate && (votedFor == RaftStorage.NO_VOTE || votedFor == v.from());
            if (grant) {
                if (votedFor != v.from()) {
                    votedFor = v.from();
                    voteDirty = true;
                }
                role = Role.FOLLOWER; // we may have been a pre-candidate
                resetElectionTimer();
            }
        }
        events.log(!v.pre(), Stage.ELECTION, () -> {
            String who = "node " + v.from() + (v.pre() ? " (pre-vote)" : "") + " in term " + term;
            return grant ? "voting for " + who
                    : "refusing my vote to " + who + ": " + (!upToDate ? "its log is behind mine"
                            : v.pre() ? "I still have a leader" : "I already voted for node " + votedFor);
        });
        outbox.add(new VoteResponse(id, v.from(), term, v.pre(), grant));
    }

    private void onVoteResponse(VoteResponse v) throws IOException {
        events.log(!v.pre() && role == Role.CANDIDATE, Stage.ELECTION, () -> "node " + v.from()
                + (v.granted() ? " votes for me" : " refuses me its vote") + (v.pre() ? " (pre-vote)" : "")
                + " in term " + term + ", need " + majority + " of " + cfg.members().size() + " votes");
        if (v.granted() && role == (v.pre() ? Role.PRE_CANDIDATE : Role.CANDIDATE)) {
            addVote(v.from(), v.pre());
        }
    }

    private void becomeFollower(long newTerm, int leader) {
        if (newTerm > term) {
            term = newTerm;
            votedFor = RaftStorage.NO_VOTE;
            voteDirty = true;
        }
        if (role == Role.LEADER) {
            for (PendingRead r : reads) {
                failedReads.add(r.id);
            }
            reads.clear();
            peers.clear();
            resetElectionTimer();
        }
        role = Role.FOLLOWER;
        leaderId = leader;
    }

    private void becomeLeader() throws IOException {
        role = Role.LEADER;
        leaderId = id;
        failedAttempts = 0;
        events.info(Stage.ELECTION, () -> "won the election: I am the LEADER of term " + term);
        peers.clear();
        for (int m : cfg.members()) {
            if (m != id) {
                peers.put(m, new Peer(m, log.lastIndex() + 1));
            }
        }
        round = 0;
        quorumElapsed = 0;
        heartbeatDue = true;
        // Entries from earlier terms can only be committed along with one from this term, so add one.
        termStartIndex = appendLocal(new byte[0]);
    }

    private void resetElectionTimer() {
        elapsed = 0;
        electionTimeout = cfg.electionTicks() + random.nextInt(cfg.electionTicks());
    }

    private void persistVote() throws IOException {
        if (voteDirty) {
            storage.saveVote(term, votedFor);
            voteDirty = false;
        }
    }

    // ------------------------------------------------------------- follower side of replication

    private void onAppendRequest(AppendRequest a) throws IOException {
        if (!followLeader(a.from())) {
            return;
        }
        long snapIndex = log.snapshot().index();
        if (a.entries().isEmpty()) {
            events.detail(Stage.REPLICATE, () -> "heartbeat from leader node " + a.from());
        }
        if (a.prevIndex() > log.lastIndex()) {
            reject(a, log.lastIndex() + 1);
            return;
        }
        // Anything the snapshot covers is committed, so it matches the leader by definition.
        if (a.prevIndex() > snapIndex && log.termAt(a.prevIndex()) != a.prevTerm()) {
            // Skip back over the whole conflicting term rather than one entry per round trip.
            long conflictTerm = log.termAt(a.prevIndex());
            long i = a.prevIndex();
            while (i - 1 > commitIndex && log.termAt(i - 1) == conflictTerm) {
                i--;
            }
            reject(a, i);
            return;
        }
        persistVote(); // the log must never contain a term newer than the durable one
        for (LogEntry e : a.entries()) {
            if (e.index() <= snapIndex) {
                continue;
            }
            if (e.index() <= log.lastIndex()) {
                if (log.termAt(e.index()) == e.term()) {
                    continue; // already have it; must not truncate, this may be an old message
                }
                if (e.index() <= commitIndex) {
                    throw new IllegalStateException("leader " + a.from() + " contradicts committed entry " + e);
                }
                events.info(Stage.REPLICATE, () -> "dropping " + Describe.range(e.index(), log.lastIndex())
                        + ": never committed, and leader node " + a.from() + " has something else there");
                log.truncateFrom(e.index());
            }
            events.info(Stage.REPLICATE, () -> "received entry " + e.index() + " from leader node " + a.from()
                    + ": " + Describe.entry(e, Describe.SHORT));
            log.append(e);
        }
        long lastNew = a.prevIndex() + a.entries().size();
        long newCommit = Math.min(a.leaderCommit(), lastNew);
        if (newCommit > commitIndex) {
            events.info(Stage.REPLICATE, () -> "leader node " + a.from() + " says "
                    + Describe.range(commitIndex + 1, newCommit) + " committed");
            commitIndex = newCommit;
        }
        outbox.add(new AppendResponse(id, a.from(), term, true, lastNew, a.round()));
    }

    private void reject(AppendRequest a, long retryFrom) {
        events.info(Stage.REPLICATE, () -> "my log does not match leader node " + a.from() + " before entry "
                + (a.prevIndex() + 1) + ": asking it to resend from " + retryFrom);
        outbox.add(new AppendResponse(id, a.from(), term, false, retryFrom, a.round()));
    }

    private void onSnapshotRequest(SnapshotRequest m) throws IOException {
        if (!followLeader(m.from())) {
            return;
        }
        RaftSnapshot s = m.snapshot();
        if (s.index() > commitIndex) {
            events.info(Stage.SNAPSHOT, () -> "received a snapshot from leader node " + m.from()
                    + " covering entries 1-" + s.index() + " (" + s.data().length + " bytes)");
            persistVote();
            log.adopt(s);
            commitIndex = s.index();
            appliedIndex = s.index();
            toRestore = s;
        }
        outbox.add(new AppendResponse(id, m.from(), term, true, s.index(), m.round()));
    }

    /** Called for messages only the leader of the current term sends. */
    private boolean followLeader(int leader) {
        if (role == Role.LEADER) {
            return false; // two leaders in one term can't happen; don't let a confused peer depose us
        }
        if (leaderId != leader) {
            events.info(Stage.ELECTION, () -> "following node " + leader + ", the leader of term " + term);
        }
        failedAttempts = 0;
        becomeFollower(term, leader);
        resetElectionTimer();
        return true;
    }

    // ------------------------------------------------------------- leader side of replication

    private long appendLocal(byte[] command) throws IOException {
        persistVote();
        LogEntry e = new LogEntry(log.lastIndex() + 1, term, command);
        log.append(e);
        return e.index();
    }

    private void onAppendResponse(AppendResponse r) {
        Peer p = peers.get(r.from());
        if (role != Role.LEADER || p == null) {
            return;
        }
        // Even a rejection proves the follower still recognised us as leader in that round.
        p.active = true;
        p.ackedRound = Math.max(p.ackedRound, r.round());
        if (r.success()) {
            if (r.index() > p.match) {
                events.info(Stage.REPLICATE, () -> "node " + p.id + " has stored everything up to entry " + r.index());
            }
            p.match = Math.max(p.match, r.index());
            p.next = Math.max(p.next, p.match + 1);
            p.probing = false;
            p.snapshotWait = 0;
        } else {
            // Either the first probe missed or a pipelined message was lost. Go back.
            p.next = Math.max(p.match + 1, Math.min(r.index(), log.lastIndex() + 1));
            p.probing = true;
            p.probeSent = false;
            events.info(Stage.REPLICATE, () -> "node " + p.id + " is behind: resending from entry " + p.next);
        }
    }

    private void sendTo(Peer p, boolean heartbeat) {
        RaftSnapshot snap = log.snapshot();
        if (p.next <= snap.index()) {
            if (p.snapshotWait == 0) {
                events.log(snap.index() > p.announced, Stage.SNAPSHOT, () -> "sending node " + p.id
                        + " a snapshot of entries 1-" + snap.index() + ", it is too far behind for the log");
                p.announced = Math.max(p.announced, snap.index());
                outbox.add(new SnapshotRequest(id, p.id, term, snap, round));
                p.snapshotWait = 4 * cfg.electionTicks();
            } else if (heartbeat) {
                outbox.add(append(p, snap.index(), List.of()));
            }
            return;
        }
        if (heartbeat) {
            p.probeSent = false; // the last probe may have been lost
        }
        while (true) {
            boolean room = p.probing ? !p.probeSent : p.next - p.match <= cfg.maxInflightEntries();
            List<LogEntry> batch = room ? log.batch(p.next, cfg.maxBatchBytes()) : List.of();
            if (batch.isEmpty() && !heartbeat) {
                return;
            }
            if (batch.isEmpty()) {
                events.detail(Stage.REPLICATE, () -> "heartbeat to node " + p.id);
            } else {
                long end = p.next + batch.size() - 1;
                events.log(end > p.announced, Stage.REPLICATE,
                        () -> "sending " + Describe.range(p.next, end) + " to node " + p.id);
                p.announced = Math.max(p.announced, end);
            }
            outbox.add(append(p, p.next - 1, batch));
            heartbeat = false;
            if (p.probing) {
                p.probeSent = true;
                return;
            }
            // Assume it arrives. If not, the next message's prevIndex won't fit and is rejected.
            p.next += batch.size();
        }
    }

    private AppendRequest append(Peer p, long prev, List<LogEntry> batch) {
        return new AppendRequest(id, p.id, term, prev, log.termAt(prev), batch, commitIndex, round);
    }

    /** Only called right after a sync, so our own whole log counts as stored. */
    private void advanceCommit() {
        long candidate = majorityOf(log.lastIndex(), false);
        // Counting replicas is only valid for entries of our own term (Raft paper, section 5.4.2).
        if (candidate > commitIndex && log.termAt(candidate) == term) {
            events.info(Stage.REPLICATE, () -> Describe.range(commitIndex + 1, candidate) + " stored by at least "
                    + majority + " of " + cfg.members().size() + " nodes: committed");
            commitIndex = candidate;
        }
    }

    /** The highest value that a majority of nodes has reached. */
    private long majorityOf(long own, boolean rounds) {
        long[] v = new long[peers.size() + 1];
        int n = 0;
        v[n++] = own;
        for (Peer p : peers.values()) {
            v[n++] = rounds ? p.ackedRound : p.match;
        }
        Arrays.sort(v);
        return v[v.length - majority];
    }

    // ------------------------------------------------------------- reads

    /**
     * A read may be answered once a majority has acknowledged a broadcast sent after the read
     * arrived: no newer leader can have committed anything before that. Until our first entry
     * commits we don't know the true commit index, so reads wait for it.
     */
    private void startReads() {
        if (commitIndex < termStartIndex) {
            return;
        }
        boolean started = false;
        for (PendingRead r : reads) {
            if (r.round == 0) {
                if (!started) {
                    round++;
                    started = true;
                }
                r.round = round;
            }
        }
        heartbeatDue |= started;
    }

    private List<Long> finishReads() {
        List<Long> ready = new ArrayList<>();
        if (role == Role.LEADER && !reads.isEmpty()) {
            long confirmed = majorityOf(round, true);
            // Everything committed so far is in this Output, so the read index is always applied.
            reads.removeIf(r -> r.round != 0 && r.round <= confirmed && ready.add(r.id));
        }
        return ready;
    }

    // ------------------------------------------------------------- state

    public int id() {
        return id;
    }

    public Role role() {
        return role;
    }

    public long term() {
        return term;
    }

    /** The leader of the current term as far as this node knows, or {@link #NO_LEADER}. */
    public int leaderId() {
        return leaderId;
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long appliedIndex() {
        return appliedIndex;
    }

    public long lastIndex() {
        return log.lastIndex();
    }

    public long snapshotIndex() {
        return log.snapshot().index();
    }

    /** Approximate bytes of log held since the last snapshot. */
    public long logBytes() {
        return log.bytes();
    }
}
