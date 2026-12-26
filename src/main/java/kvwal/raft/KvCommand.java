package kvwal.raft;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * A replicated write. {@code clientId} and {@code requestId} identify it across retries, so a
 * client that didn't hear back can safely send it again. {@code value} is null for a delete.
 */
record KvCommand(String clientId, long requestId, String key, byte[] value) {
    /** Largest encoded command. Keeps batches small and well below the log's record limit. */
    static final int MAX_BYTES = 4 * 1024 * 1024;

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try {
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeBoolean(value != null);
            Wire.writeString(out, clientId);
            out.writeLong(requestId);
            Wire.writeString(out, key);
            if (value != null) {
                Wire.writeBytes(out, value);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // in-memory stream
        }
        return bytes.toByteArray();
    }

    static KvCommand decode(byte[] b) {
        try {
            DataInputStream in = Wire.reader(b);
            boolean put = in.readBoolean();
            return new KvCommand(Wire.readString(in), in.readLong(), Wire.readString(in),
                    put ? Wire.readBytes(in) : null);
        } catch (IOException e) {
            throw new UncheckedIOException("malformed command in the log", e);
        }
    }
}
