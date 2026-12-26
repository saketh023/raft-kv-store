package kvwal.raft;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;

import kvwal.raft.EventLog.Stage;

/**
 * Moves bytes: one outgoing connection and thread per peer, one thread per incoming connection.
 * Raft tolerates lost messages, so when a peer is slow or down its messages are simply dropped.
 *
 * <p>There is no authentication or encryption. Run it on a trusted network only.
 */
final class TcpTransport implements Closeable {
    private static final int QUEUE = 256;
    private static final int CONNECT_TIMEOUT_MS = 500;
    private static final int RECONNECT_DELAY_MS = 100;

    private final ServerSocket server = new ServerSocket();
    private final Map<Integer, BlockingQueue<Message>> queues = new HashMap<>();
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final Consumer<Message> onMessage;
    private final Function<ClientProtocol.Request, ClientProtocol.Response> onRequest;
    private final EventLog events;
    private volatile boolean closed;

    /** {@code onRequest} runs on the client's own connection thread and may block. */
    TcpTransport(int id, Map<Integer, InetSocketAddress> members, Consumer<Message> onMessage,
            Function<ClientProtocol.Request, ClientProtocol.Response> onRequest, EventLog events) throws IOException {
        this.onMessage = onMessage;
        this.onRequest = onRequest;
        this.events = events;
        try {
            server.setReuseAddress(!System.getProperty("os.name", "").startsWith("Windows"));
            server.bind(members.get(id));
        } catch (IOException e) {
            server.close();
            throw new IOException("node " + id + " cannot listen on " + members.get(id), e);
        }
        members.forEach((peer, address) -> {
            if (peer != id) {
                BlockingQueue<Message> q = new ArrayBlockingQueue<>(QUEUE);
                queues.put(peer, q);
                daemon("raft-" + id + "-to-" + peer, () -> sendLoop(peer, address, q));
            }
        });
        daemon("raft-" + id + "-accept", this::acceptLoop);
    }

    void send(Message m) {
        BlockingQueue<Message> q = queues.get(m.to());
        if (q != null) {
            q.offer(m); // full: drop
        }
    }

    private void sendLoop(int peer, InetSocketAddress address, BlockingQueue<Message> q) {
        boolean connected = false;
        boolean reported = false; // that it is unreachable
        while (!closed) {
            try (Socket s = new Socket()) {
                sockets.add(s);
                try {
                    // A fresh InetSocketAddress so a changed DNS entry is picked up.
                    s.connect(new InetSocketAddress(address.getHostString(), address.getPort()), CONNECT_TIMEOUT_MS);
                    s.setTcpNoDelay(true);
                    connected = true;
                    events.info(Stage.NETWORK, () -> "connected to node " + peer + " at " + address);
                    DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream(), 64 * 1024));
                    out.writeByte(Wire.HELLO_PEER);
                    while (!closed) {
                        Message m = q.take();
                        do {
                            Wire.writeFrame(out, Wire.encode(m));
                        } while ((m = q.poll()) != null);
                        out.flush();
                    }
                } finally {
                    sockets.remove(s);
                }
            } catch (IOException e) {
                q.clear(); // stale by the time the peer is back
                if (closed) {
                    return;
                }
                String what = connected ? "lost the connection to node " : "cannot reach node ";
                events.log(connected || !reported, Stage.NETWORK,
                        () -> what + peer + " at " + address + ", will keep trying");
                connected = false;
                reported = true;
                try {
                    Thread.sleep(RECONNECT_DELAY_MS);
                } catch (InterruptedException i) {
                    return;
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket s = server.accept();
                sockets.add(s);
                daemon("raft-connection-" + s.getRemoteSocketAddress(), () -> serve(s));
                if (closed) {
                    s.close(); // raced with close()
                }
            } catch (IOException e) {
                if (!closed) {
                    System.err.println("raft: accept failed: " + e);
                    try {
                        Thread.sleep(RECONNECT_DELAY_MS); // e.g. out of file descriptors
                    } catch (InterruptedException i) {
                        return;
                    }
                }
            }
        }
    }

    private void serve(Socket s) {
        try (s) {
            s.setTcpNoDelay(true);
            DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), 64 * 1024));
            int hello = in.read();
            if (hello == Wire.HELLO_PEER) {
                while (!closed) {
                    onMessage.accept(Wire.decode(Wire.readFrame(in, Wire.MAX_PEER_FRAME)));
                }
            } else if (hello == Wire.HELLO_CLIENT) {
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
                while (!closed) {
                    byte[] frame = Wire.readFrame(in, Wire.MAX_CLIENT_FRAME);
                    Wire.writeFrame(out, onRequest.apply(ClientProtocol.Request.decode(frame)).encode());
                    out.flush();
                }
            }
        } catch (IOException e) {
            // The other side went away or sent garbage; either way this connection is done.
        } finally {
            sockets.remove(s);
        }
    }

    private static void daemon(String name, Runnable r) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        t.start();
    }

    @Override
    public void close() throws IOException {
        closed = true;
        server.close();
        for (Socket s : sockets) {
            s.close();
        }
        // Senders idle in take() only notice closed after a message; give them one.
        queues.values().forEach(q -> q.offer(new Message.VoteResponse(0, 0, 0, true, false)));
    }
}
