package kvwal.raft;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import kvwal.raft.ClientProtocol.Request;
import kvwal.raft.ClientProtocol.Response;

/**
 * Talks to a cluster: finds the leader, follows it when it changes, and retries until a deadline.
 * Reads and writes are linearizable, and a retried write takes effect at most once.
 *
 * <p>Thread-safe, but runs one operation at a time. Use one client per thread for parallelism.
 */
public final class KvClient implements AutoCloseable {
    private static final int CONNECT_TIMEOUT_MS = 500;
    private static final int READ_TIMEOUT_MS = 6_000; // a little more than the server's own limit
    private static final int RETRY_DELAY_MS = 50;

    private final Map<Integer, InetSocketAddress> members;
    private final List<Integer> ids;
    private final long timeoutMillis;
    private final String clientId = UUID.randomUUID().toString();
    private long requestId;

    private int target;
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;

    public KvClient(Map<Integer, InetSocketAddress> members) {
        this(members, 15_000);
    }

    /** @param timeoutMillis how long an operation keeps retrying before it throws */
    public KvClient(Map<Integer, InetSocketAddress> members, long timeoutMillis) {
        if (members.isEmpty()) {
            throw new IllegalArgumentException("no members");
        }
        this.members = Map.copyOf(members);
        this.ids = new ArrayList<>(this.members.keySet());
        this.timeoutMillis = timeoutMillis;
        this.target = ids.get(0);
    }

    /** Returns the value, or null if absent. */
    public synchronized byte[] get(String key) throws IOException {
        Response r = call(Request.get(Objects.requireNonNull(key, "key")));
        return r.status() == ClientProtocol.Status.NOT_FOUND ? null : r.value();
    }

    public String getString(String key) throws IOException {
        byte[] v = get(key);
        return v == null ? null : new String(v, StandardCharsets.UTF_8);
    }

    /**
     * Returns once a majority of nodes has stored the write. If it throws IOException the outcome
     * is unknown: the write may have happened or may still happen, until this client's next
     * successful write.
     */
    public synchronized void put(String key, byte[] value) throws IOException {
        write(key, Objects.requireNonNull(value, "value"));
    }

    public void put(String key, String value) throws IOException {
        put(key, value.getBytes(StandardCharsets.UTF_8));
    }

    /** Deleting a missing key is allowed. Failure works as for {@link #put(String, byte[])}. */
    public synchronized void delete(String key) throws IOException {
        write(key, null);
    }

    private void write(String key, byte[] value) throws IOException {
        KvCommand c = new KvCommand(clientId, ++requestId, Objects.requireNonNull(key, "key"), value);
        Request q = Request.write(c);
        if (q.command().length > KvCommand.MAX_BYTES) {
            throw new IllegalArgumentException("key and value too large: " + q.command().length + " bytes");
        }
        call(q);
    }

    /** Asks one specific node to describe itself. */
    public synchronized String status(int id) throws IOException {
        if (!members.containsKey(id)) {
            throw new IllegalArgumentException("unknown node " + id);
        }
        moveTo(id);
        try {
            return new String(exchange(Request.status()).value(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            disconnect();
            throw e;
        }
    }

    private Response call(Request q) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        IOException last = null;
        do {
            try {
                Response r = exchange(q);
                switch (r.status()) {
                    case OK, NOT_FOUND -> {
                        return r;
                    }
                    case BAD_REQUEST -> throw new IllegalArgumentException("the server rejected the request");
                    case NOT_LEADER -> {
                        if (r.leader() != target && members.containsKey(r.leader())) {
                            moveTo(r.leader());
                            continue; // a definite hint: no need to wait
                        }
                        moveOn();
                    }
                    case RETRY -> { }
                }
            } catch (IOException e) {
                last = e;
                disconnect();
                moveOn();
            }
            pause();
        } while (System.nanoTime() - deadline < 0);
        throw new IOException("no answer from the cluster within " + timeoutMillis + " ms", last);
    }

    private Response exchange(Request q) throws IOException {
        if (socket == null) {
            InetSocketAddress a = members.get(target);
            Socket s = new Socket();
            try {
                s.connect(new InetSocketAddress(a.getHostString(), a.getPort()), CONNECT_TIMEOUT_MS);
                s.setSoTimeout(READ_TIMEOUT_MS);
                s.setTcpNoDelay(true);
                in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
                out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
                out.writeByte(Wire.HELLO_CLIENT);
            } catch (IOException e) {
                s.close();
                throw e;
            }
            socket = s;
        }
        Wire.writeFrame(out, q.encode());
        out.flush();
        return Response.decode(Wire.readFrame(in, Wire.MAX_CLIENT_FRAME));
    }

    private void moveOn() {
        moveTo(ids.get((ids.indexOf(target) + 1) % ids.size()));
    }

    private void moveTo(int id) {
        if (id != target) {
            disconnect();
            target = id;
        }
    }

    private static void pause() throws IOException {
        try {
            Thread.sleep(RETRY_DELAY_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
    }

    private void disconnect() {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException e) {
                // Nothing useful to do.
            }
            socket = null;
        }
    }

    @Override
    public synchronized void close() {
        disconnect();
    }
}
