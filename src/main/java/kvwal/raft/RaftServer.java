package kvwal.raft;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import kvwal.raft.ClientProtocol.Request;
import kvwal.raft.ClientProtocol.Response;
import kvwal.raft.ClientProtocol.Status;
import kvwal.raft.EventLog.Stage;

/**
 * A running node: drives a {@link RaftCore} with real time, disk and network, and applies committed
 * commands to the key-value map.
 *
 * <p>One thread owns the core, the storage and the map. Other threads only put events on its queue.
 * It takes every waiting event, then drains the core once, so concurrent writes share an fsync.
 *
 * <p>If the disk fails, the node stops: after a failed fsync there is no knowing what is stored, and
 * the rest of the cluster carries on without it.
 */
public final class RaftServer implements AutoCloseable {
    /** How much a node prints to standard output about what it is doing. */
    public enum LogLevel {
        OFF,
        /** Elections, connections, client requests, and every entry's way through the cluster. */
        NORMAL,
        /** Also heartbeats and repeated attempts, several lines a second even when idle. */
        VERBOSE
    }

    public static final class Options {
        private int tickMillis = 50;
        private int electionTicks = 10;
        private int heartbeatTicks = 2;
        private long compactionThresholdBytes = 16L * 1024 * 1024;
        private LogLevel logLevel = LogLevel.OFF;

        public Options logLevel(LogLevel level) {
            this.logLevel = Objects.requireNonNull(level);
            return this;
        }

        /** Length of one tick; election and heartbeat times are multiples of it. */
        public Options tickMillis(int ms) {
            if (ms < 1) {
                throw new IllegalArgumentException("tick must be positive");
            }
            this.tickMillis = ms;
            return this;
        }

        public Options electionTicks(int n) {
            this.electionTicks = n;
            return this;
        }

        public Options heartbeatTicks(int n) {
            this.heartbeatTicks = n;
            return this;
        }

        /** Log size that triggers a snapshot. */
        public Options compactionThresholdBytes(long bytes) {
            this.compactionThresholdBytes = bytes;
            return this;
        }
    }

    /** A moment in the life of a node. */
    public record NodeStatus(int id, RaftCore.Role role, long term, int leaderId, long lastIndex,
            long commitIndex, long appliedIndex, long snapshotIndex, int keys) {
    }

    private interface Event {
        void run() throws IOException;
    }

    private record PendingWrite(long term, CompletableFuture<Response> reply) {
    }

    private record PendingRead(String key, CompletableFuture<Response> reply) {
    }

    private static final int MAX_EVENTS_PER_DRAIN = 1024;
    private static final long REQUEST_TIMEOUT_MS = 5_000;

    private final Options opts;
    private final EventLog log;
    private final DiskStorage storage;
    private final RaftCore core;
    private final TcpTransport transport;
    private final Thread loop;
    private final BlockingQueue<Event> events = new ArrayBlockingQueue<>(8192);

    // Owned by the loop thread.
    private final KvStateMachine machine = new KvStateMachine();
    private final TreeMap<Long, PendingWrite> writes = new TreeMap<>();
    private final Map<Long, PendingRead> reads = new HashMap<>();
    private long nextReadId;

    private volatile boolean stopping;
    private volatile Throwable failure;
    private volatile NodeStatus status;

    private RaftServer(int id, Map<Integer, InetSocketAddress> members, Path dir, Options opts) throws IOException {
        this.opts = opts;
        RaftCore.Config d = RaftCore.Config.defaults(id, members.keySet());
        RaftCore.Config cfg = new RaftCore.Config(id, members.keySet(), opts.electionTicks, opts.heartbeatTicks,
                d.maxBatchBytes(), d.maxInflightEntries());
        this.storage = DiskStorage.open(dir);
        this.log = new EventLog(id, opts.logLevel, System.out);
        try {
            this.core = new RaftCore(cfg, storage, new Random(), log);
            log.info(Stage.NODE, () -> "starting with data in " + dir.toAbsolutePath() + ": term " + core.term()
                    + ", log up to entry " + core.lastIndex() + ", snapshot up to " + core.snapshotIndex()
                    + "; cluster is " + members);
            this.status = currentStatus();
            this.transport = new TcpTransport(id, members, m -> events.offer(() -> core.receive(m)),
                    this::handle, log);
        } catch (IOException | RuntimeException e) {
            storage.close();
            log.close();
            throw e;
        }
        this.loop = new Thread(this::run, "raft-" + id);
        loop.start();
    }

    /**
     * Starts a node.
     *
     * @param members address of every node, including this one; must be identical on all nodes and
     *                must not change over the life of the cluster
     * @param dir     this node's own data directory. Never start a node with an empty directory in
     *                place of one it lost: it has forgotten its votes and could help elect a leader
     *                that lacks committed writes
     */
    public static RaftServer start(int id, Map<Integer, InetSocketAddress> members, Path dir, Options opts)
            throws IOException {
        return new RaftServer(id, members, dir, opts);
    }

    // ------------------------------------------------------------- the loop

    private void run() {
        try {
            long tickNanos = TimeUnit.MILLISECONDS.toNanos(opts.tickMillis);
            long nextTick = System.nanoTime() + tickNanos;
            List<Event> batch = new ArrayList<>();
            while (!stopping) {
                Event first = events.poll(Math.max(0, nextTick - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (first != null) {
                    batch.add(first);
                    events.drainTo(batch, MAX_EVENTS_PER_DRAIN - 1);
                    for (Event e : batch) {
                        e.run();
                    }
                    batch.clear();
                }
                long now = System.nanoTime();
                if (now - nextTick >= 0) {
                    core.tick();
                    // After a stall (GC, slow disk) don't replay the missed ticks: that would start
                    // an election before the leader's waiting heartbeats are even looked at.
                    nextTick = now + tickNanos;
                }
                process(core.drain());
                if (core.logBytes() > opts.compactionThresholdBytes && core.appliedIndex() > core.snapshotIndex()) {
                    core.compact(core.appliedIndex(), machine.snapshot());
                    log.info(Stage.SNAPSHOT, () -> "log grew large: replaced entries 1-" + core.snapshotIndex()
                            + " with a snapshot of the " + machine.size() + " keys");
                }
                status = currentStatus();
            }
        } catch (InterruptedException e) {
            // Only close() interrupts.
        } catch (Throwable t) {
            failure = t;
            System.err.println("raft: node " + core.id() + " stopped by " + t);
            t.printStackTrace();
        } finally {
            stopping = true;
            writes.values().forEach(w -> w.reply().complete(Response.of(Status.RETRY)));
            reads.values().forEach(r -> r.reply().complete(Response.of(Status.RETRY)));
            closeQuietly(transport);
            closeQuietly(storage);
            log.info(Stage.NODE, () -> failure == null ? "stopped" : "stopped by " + failure);
            log.close();
        }
    }

    private void process(RaftCore.Output out) {
        out.messages().forEach(transport::send);
        if (out.snapshot() != null) {
            machine.restore(out.snapshot().data());
            log.info(Stage.SNAPSHOT, () -> "loaded " + machine.size() + " keys from the snapshot of entries 1-"
                    + out.snapshot().index());
            Map<Long, PendingWrite> covered = writes.headMap(out.snapshot().index(), true);
            covered.values().forEach(w -> w.reply().complete(Response.of(Status.RETRY)));
            covered.clear();
        }
        for (LogEntry e : out.committed()) {
            if (!e.isNoOp()) {
                boolean isNew = machine.apply(e.command());
                log.info(Stage.STORE, () -> (isNew ? "applied entry " : "skipped a repeated request in entry ")
                        + e.index() + ": " + Describe.entry(e, Describe.SHORT));
            }
            PendingWrite w = writes.remove(e.index());
            if (w != null) {
                // A different term means another leader's entry took the slot; ours is gone.
                boolean ours = w.term() == e.term();
                log.info(Stage.CLIENT, () -> ours ? "answered the client: entry " + e.index() + " is done"
                        : "told the client to retry: its entry " + e.index() + " was replaced");
                w.reply().complete(Response.of(ours ? Status.OK : Status.RETRY));
            }
        }
        for (long id : out.readyReads()) {
            PendingRead r = reads.remove(id);
            byte[] v = machine.get(r.key());
            log.info(Stage.CLIENT, () -> "answered GET " + Describe.text(r.key(), Describe.SHORT) + ": "
                    + (v == null ? "not found" : Describe.value(v, Describe.SHORT)));
            r.reply().complete(v == null ? Response.of(Status.NOT_FOUND) : Response.ok(v));
        }
        for (long id : out.failedReads()) {
            reads.remove(id).reply().complete(Response.notLeader(core.leaderId()));
        }
        if (core.role() != RaftCore.Role.LEADER && !writes.isEmpty()) {
            // They may still commit under the next leader, so the outcome is unknown.
            log.info(Stage.CLIENT, () -> "told " + writes.size() + " waiting client(s) to retry with the next leader");
            for (Iterator<PendingWrite> it = writes.values().iterator(); it.hasNext(); it.remove()) {
                it.next().reply().complete(Response.of(Status.RETRY));
            }
        }
    }

    private NodeStatus currentStatus() {
        return new NodeStatus(core.id(), core.role(), core.term(), core.leaderId(), core.lastIndex(),
                core.commitIndex(), core.appliedIndex(), core.snapshotIndex(), machine.size());
    }

    // ------------------------------------------------------------- client requests

    /** Runs on a connection thread. */
    private Response handle(Request q) {
        CompletableFuture<Response> reply = new CompletableFuture<>();
        Event event;
        switch (q.kind()) {
            case STATUS:
                return Response.ok(status.toString().getBytes(StandardCharsets.UTF_8));
            case GET:
                event = () -> {
                    long id = nextReadId++;
                    boolean accepted = core.requestRead(id);
                    logRequest(() -> "GET " + Describe.text(q.key(), Describe.SHORT), accepted
                            ? "checking that I am still the leader" : null);
                    if (accepted) {
                        reads.put(id, new PendingRead(q.key(), reply));
                    } else {
                        reply.complete(Response.notLeader(core.leaderId()));
                    }
                };
                break;
            default:
                if (!isValid(q.command())) {
                    return Response.of(Status.BAD_REQUEST);
                }
                event = () -> {
                    long index = core.propose(q.command());
                    logRequest(() -> Describe.command(KvCommand.decode(q.command()), Describe.SHORT),
                            index < 0 ? null : "adding it to my log as entry " + index);
                    if (index < 0) {
                        reply.complete(Response.notLeader(core.leaderId()));
                    } else {
                        writes.put(index, new PendingWrite(core.term(), reply));
                    }
                };
        }
        if (stopping || !events.offer(event)) {
            return Response.of(Status.RETRY);
        }
        try {
            return reply.get(REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | ExecutionException e) {
            return Response.of(Status.RETRY);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Response.of(Status.RETRY);
        }
    }

    /** {@code plan} is what happens next, or null if this node can't help. */
    private void logRequest(Supplier<String> request, String plan) {
        log.info(Stage.CLIENT, () -> "client asks: " + request.get() + "; " + (plan != null ? plan
                : core.leaderId() == RaftCore.NO_LEADER ? "refused, there is no leader right now"
                : "sending the client to node " + core.leaderId() + ", the leader"));
    }

    /** A malformed command must be stopped here: once committed, it would stop every node. */
    private static boolean isValid(byte[] command) {
        if (command.length > KvCommand.MAX_BYTES) {
            return false;
        }
        try {
            KvCommand.decode(command);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    // ------------------------------------------------------------- lifecycle

    public NodeStatus status() {
        return status;
    }

    /** What stopped the node, or null if it is running or was closed normally. */
    public Throwable failure() {
        return failure;
    }

    /** Waits until the node stops. */
    public void join() throws InterruptedException {
        loop.join();
    }

    @Override
    public void close() {
        stopping = true;
        events.offer(() -> { }); // wake the loop; if the queue is full it is awake already
        boolean interrupted = false;
        while (true) {
            try {
                loop.join();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(AutoCloseable c) {
        try {
            c.close();
        } catch (Exception e) {
            System.err.println("raft: close failed: " + e);
        }
    }
}
