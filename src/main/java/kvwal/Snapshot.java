package kvwal;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.CRC32;
import java.util.zip.CheckedOutputStream;

/**
 * A full copy of the map as of sequence number {@code lastSeq}.
 *
 * <pre>
 *   magic:int32 version:int32 lastSeq:int64 count:int32
 *   count x ( keyLen:int32 key[keyLen] valueLen:int32 value[valueLen] )
 *   crc:int32   (CRC32 of every byte before it)
 * </pre>
 *
 * Written to a temp file, fsynced, then atomically renamed, so a reader sees either the old
 * snapshot or the complete new one. A checksum failure therefore means real disk damage and is
 * reported as an error rather than repaired.
 */
public final class Snapshot {
    static final int MAGIC = 0x4B56534E; // "KVSN"
    static final int VERSION = 1;

    public record Loaded(long lastSeq, Map<String, byte[]> entries) {
    }

    private Snapshot() {
    }

    public static void write(Path path, long lastSeq, Map<String, byte[]> entries) throws IOException {
        Path tmp = Fs.tmpSibling(path);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            OutputStream raw = new BufferedOutputStream(Channels.newOutputStream(ch), 64 * 1024);
            CheckedOutputStream checked = new CheckedOutputStream(raw, new CRC32());
            DataOutputStream out = new DataOutputStream(checked);
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeLong(lastSeq);
            out.writeInt(entries.size());
            for (Map.Entry<String, byte[]> e : entries.entrySet()) {
                byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                out.writeInt(k.length);
                out.write(k);
                out.writeInt(e.getValue().length);
                out.write(e.getValue());
            }
            out.flush();
            int crc = (int) checked.getChecksum().getValue();
            new DataOutputStream(raw).writeInt(crc);
            raw.flush();
            ch.force(true);
        }
        Fs.atomicReplace(tmp, path);
    }

    /** Returns null if there is no snapshot. */
    public static Loaded read(Path path) throws IOException {
        if (!Files.exists(path)) {
            return null;
        }
        byte[] buf = Files.readAllBytes(path);
        if (buf.length < 24) {
            throw new CorruptLogException("snapshot too short", 0);
        }
        CRC32 crc = new CRC32();
        crc.update(buf, 0, buf.length - 4);
        ByteBuffer b = ByteBuffer.wrap(buf);
        if ((int) crc.getValue() != b.getInt(buf.length - 4)) {
            throw new CorruptLogException("snapshot checksum mismatch", -1);
        }
        if (b.getInt() != MAGIC) {
            throw new CorruptLogException("not a snapshot file (bad magic)", 0);
        }
        int version = b.getInt();
        if (version != VERSION) {
            throw new CorruptLogException("unsupported snapshot version " + version, 4);
        }
        long lastSeq = b.getLong();
        int count = b.getInt();
        Map<String, byte[]> entries = new HashMap<>(Math.max(16, count * 2));
        for (int i = 0; i < count; i++) {
            byte[] k = new byte[b.getInt()];
            b.get(k);
            byte[] v = new byte[b.getInt()];
            b.get(v);
            entries.put(new String(k, StandardCharsets.UTF_8), v);
        }
        if (b.position() != buf.length - 4) {
            throw new CorruptLogException("snapshot has trailing bytes", b.position());
        }
        return new Loaded(lastSeq, entries);
    }
}
