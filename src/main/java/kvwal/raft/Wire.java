package kvwal.raft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import kvwal.raft.Message.AppendRequest;
import kvwal.raft.Message.AppendResponse;
import kvwal.raft.Message.SnapshotRequest;
import kvwal.raft.Message.VoteRequest;
import kvwal.raft.Message.VoteResponse;

/** Binary encodings. A frame on a connection is length:int32 followed by that many bytes. */
final class Wire {
    /** First byte on a connection: who is calling. */
    static final int HELLO_PEER = 'R';
    static final int HELLO_CLIENT = 'C';

    /** Also the largest snapshot that can be transferred. */
    static final int MAX_PEER_FRAME = 512 * 1024 * 1024;
    static final int MAX_CLIENT_FRAME = KvCommand.MAX_BYTES + 64 * 1024;

    private Wire() {
    }

    static void writeFrame(DataOutputStream out, byte[] body) throws IOException {
        out.writeInt(body.length);
        out.write(body);
    }

    static byte[] readFrame(DataInputStream in, int max) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > max) {
            throw new IOException("bad frame length " + len);
        }
        byte[] body = in.readNBytes(len);
        if (body.length < len) {
            throw new IOException("connection closed inside a frame");
        }
        return body;
    }

    static void writeBytes(DataOutputStream out, byte[] b) throws IOException {
        out.writeInt(b.length);
        out.write(b);
    }

    static byte[] readBytes(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > in.available()) { // only used on in-memory streams
            throw new IOException("bad field length " + len);
        }
        return in.readNBytes(len);
    }

    static void writeString(DataOutputStream out, String s) throws IOException {
        writeBytes(out, s.getBytes(StandardCharsets.UTF_8));
    }

    static String readString(DataInputStream in) throws IOException {
        return new String(readBytes(in), StandardCharsets.UTF_8);
    }

    static DataInputStream reader(byte[] b) {
        return new DataInputStream(new ByteArrayInputStream(b));
    }

    static byte[] encode(Message m) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(m instanceof VoteRequest ? 1 : m instanceof VoteResponse ? 2
                : m instanceof AppendRequest ? 3 : m instanceof SnapshotRequest ? 4 : 5);
        out.writeInt(m.from());
        out.writeInt(m.to());
        out.writeLong(m.term());
        if (m instanceof VoteRequest v) {
            out.writeBoolean(v.pre());
            out.writeLong(v.lastLogIndex());
            out.writeLong(v.lastLogTerm());
        } else if (m instanceof VoteResponse v) {
            out.writeBoolean(v.pre());
            out.writeBoolean(v.granted());
        } else if (m instanceof AppendRequest a) {
            out.writeLong(a.prevIndex());
            out.writeLong(a.prevTerm());
            out.writeLong(a.leaderCommit());
            out.writeLong(a.round());
            out.writeInt(a.entries().size());
            for (LogEntry e : a.entries()) { // indexes are implied by prevIndex
                out.writeLong(e.term());
                writeBytes(out, e.command());
            }
        } else if (m instanceof SnapshotRequest s) {
            out.writeLong(s.round());
            out.writeLong(s.snapshot().index());
            out.writeLong(s.snapshot().term());
            writeBytes(out, s.snapshot().data());
        } else if (m instanceof AppendResponse a) {
            out.writeBoolean(a.success());
            out.writeLong(a.index());
            out.writeLong(a.round());
        }
        return bytes.toByteArray();
    }

    static Message decode(byte[] b) throws IOException {
        DataInputStream in = reader(b);
        int type = in.readByte();
        int from = in.readInt();
        int to = in.readInt();
        long term = in.readLong();
        switch (type) {
            case 1:
                return new VoteRequest(from, to, term, in.readBoolean(), in.readLong(), in.readLong());
            case 2:
                return new VoteResponse(from, to, term, in.readBoolean(), in.readBoolean());
            case 3:
                long prevIndex = in.readLong();
                long prevTerm = in.readLong();
                long commit = in.readLong();
                long round = in.readLong();
                int count = in.readInt();
                List<LogEntry> entries = new ArrayList<>();
                for (int i = 1; i <= count; i++) {
                    entries.add(new LogEntry(prevIndex + i, in.readLong(), readBytes(in)));
                }
                return new AppendRequest(from, to, term, prevIndex, prevTerm, entries, commit, round);
            case 4:
                long snapRound = in.readLong();
                return new SnapshotRequest(from, to, term,
                        new RaftSnapshot(in.readLong(), in.readLong(), readBytes(in)), snapRound);
            case 5:
                return new AppendResponse(from, to, term, in.readBoolean(), in.readLong(), in.readLong());
            default:
                throw new IOException("unknown message type " + type);
        }
    }
}
