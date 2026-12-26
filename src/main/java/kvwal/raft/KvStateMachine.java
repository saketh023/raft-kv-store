package kvwal.raft;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;

/**
 * The replicated map. Every node applies the same commands in the same order, so {@link #apply}
 * must depend on nothing but the command and the current state.
 *
 * <p>It remembers the last request applied for each client and skips repeats. Without that, a
 * retried put could be applied a second time after another client's newer write and undo it. This
 * relies on each client sending one write at a time with increasing ids. Clients are never
 * forgotten, which costs a few dozen bytes per client id.
 *
 * <p>Not thread-safe.
 */
final class KvStateMachine {
    private final Map<String, byte[]> map = new HashMap<>();
    private final Map<String, Long> lastRequest = new HashMap<>();

    /** Returns false if this was a repeat of a request already applied. */
    boolean apply(byte[] command) {
        KvCommand c = KvCommand.decode(command);
        Long last = lastRequest.get(c.clientId());
        if (last != null && c.requestId() <= last) {
            return false;
        }
        lastRequest.put(c.clientId(), c.requestId());
        if (c.value() != null) {
            map.put(c.key(), c.value());
        } else {
            map.remove(c.key());
        }
        return true;
    }

    /** The live map; callers must not modify it. */
    Map<String, byte[]> contents() {
        return map;
    }

    /** The stored array itself; callers must not modify it. */
    byte[] get(String key) {
        return map.get(key);
    }

    int size() {
        return map.size();
    }

    byte[] snapshot() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try {
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeInt(map.size());
            for (Map.Entry<String, byte[]> e : map.entrySet()) {
                Wire.writeString(out, e.getKey());
                Wire.writeBytes(out, e.getValue());
            }
            out.writeInt(lastRequest.size());
            for (Map.Entry<String, Long> e : lastRequest.entrySet()) {
                Wire.writeString(out, e.getKey());
                out.writeLong(e.getValue());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // in-memory stream
        }
        return bytes.toByteArray();
    }

    void restore(byte[] data) {
        map.clear();
        lastRequest.clear();
        try {
            DataInputStream in = Wire.reader(data);
            for (int n = in.readInt(); n > 0; n--) {
                map.put(Wire.readString(in), Wire.readBytes(in));
            }
            for (int n = in.readInt(); n > 0; n--) {
                lastRequest.put(Wire.readString(in), in.readLong());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("malformed snapshot", e);
        }
    }
}
