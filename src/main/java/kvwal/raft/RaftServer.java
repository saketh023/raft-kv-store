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
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import kvwal.raft.ClientProtocol.Request;
import kvwal.raft.ClientProtocol.Response;
import kvwal.raft.ClientProtocol.Status;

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
    public static final class Options {
        private int tickMillis = 50;
        private int electionTicks = 10;
        private int heartbeatTicks = 2;
        private long compactionThresholdBytes = 16L * 1024 * 1024;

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
        try {
            this.core = new RaftCore(cfg, storage, new Random());
            this.status = currentStatus();
            this.transport = new TcpTransport(id, members, m -> events.offer(() -> core.receive(m)), this::handle);
        } catch (IOException | RuntimeException e) {
            storage.close();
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
        }
    }

    private void process(RaftCore.Output out) {
        out.messages().forEach(transport::send);
        if (out.snapshot() != null) {
            machine.restore(out.snapshot().data());
            Map<Long, PendingWrite> covered = writes.headMap(out.snapshot().index(), true);
            covered.values().forEach(w -> w.reply().complete(Response.of(Status.RETRY)));
            covered.clear();
        }
        for (LogEntry e : out.committed()) {
            if (!e.isNoOp()) {
                machine.apply(e.command());
            }
            PendingWrite w = writes.remove(e.index());
            if (w != null) {
                // A different term means another leader's entry took the slot; ours is gone.
                w.reply().complete(Response.of(w.term() == e.term() ? Status.OK : Status.RETRY));
            }
        }
        for (long id : out.readyReads()) {
            PendingRead r = reads.remove(id);
            byte[] v = machine.get(r.key());
            r.reply().complete(v == null ? Response.of(Status.NOT_FOUND) : Response.ok(v));
        }
        for (long id : out.failedReads()) {
            reads.remove(id).reply().complete(Response.notLeader(core.leaderId()));
        }
        if (core.role() != RaftCore.Role.LEADER && !writes.isEmpty()) {
            // They may still commit under the next leader, so the outcome is unknown.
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
                    if (core.requestRead(id)) {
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
