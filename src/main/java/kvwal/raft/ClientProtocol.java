package kvwal.raft;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** What clients and nodes say to each other: one response per request, in order. */
final class ClientProtocol {
    enum Kind { GET, WRITE, STATUS }

    enum Status {
        OK,
        NOT_FOUND,
        /** Not executed here; {@code leader} says where to go, if known. */
        NOT_LEADER,
        /** Outcome unknown. Retrying with the same client and request id is safe. */
        RETRY,
        BAD_REQUEST
    }

    /** {@code key} is used by GET, {@code command} (an encoded {@link KvCommand}) by WRITE. */
    record Request(Kind kind, String key, byte[] command) {
        static Request get(String key) {
            return new Request(Kind.GET, key, new byte[0]);
        }

        static Request write(KvCommand c) {
            return new Request(Kind.WRITE, "", c.encode());
        }

        static Request status() {
            return new Request(Kind.STATUS, "", new byte[0]);
        }

        byte[] encode() throws IOException {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeByte(kind.ordinal());
            Wire.writeString(out, key);
            Wire.writeBytes(out, command);
            return bytes.toByteArray();
        }

        static Request decode(byte[] b) throws IOException {
            DataInputStream in = Wire.reader(b);
            return new Request(pick(Kind.values(), in.readByte()), Wire.readString(in), Wire.readBytes(in));
        }
    }

    record Response(Status status, int leader, byte[] value) {
        static Response of(Status s) {
            return new Response(s, RaftCore.NO_LEADER, new byte[0]);
        }

        static Response ok(byte[] value) {
            return new Response(Status.OK, RaftCore.NO_LEADER, value);
        }

        static Response notLeader(int leader) {
            return new Response(Status.NOT_LEADER, leader, new byte[0]);
        }

        byte[] encode() throws IOException {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeByte(status.ordinal());
            out.writeInt(leader);
            Wire.writeBytes(out, value);
            return bytes.toByteArray();
        }

        static Response decode(byte[] b) throws IOException {
            DataInputStream in = Wire.reader(b);
            return new Response(pick(Status.values(), in.readByte()), in.readInt(), Wire.readBytes(in));
        }
    }

    private ClientProtocol() {
    }

    private static <T> T pick(T[] values, int i) throws IOException {
        if (i < 0 || i >= values.length) {
            throw new IOException("unknown code " + i);
        }
        return values[i];
    }
}
