package kvwal;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Binary format of one log record (all integers big-endian):
 *
 * <pre>
 *   frame   = length:int32  crc:int32  payload[length]
 *   payload = op:int8  seq:int64  keyLen:int32  key[keyLen]  valueLen:int32  value[valueLen]
 * </pre>
 *
 * {@code crc} is CRC32 of the payload. {@code length} is the payload length only, so a reader can
 * tell from the 8-byte header whether the whole frame made it to disk. DELETE records have
 * valueLen = 0.
 */
public final class RecordCodec {
    public static final int HEADER_BYTES = 8;
    /** op + seq + keyLen + valueLen with an empty key and value. */
    public static final int MIN_PAYLOAD = 1 + 8 + 4 + 4;
    /** Upper bound on one record, so a damaged length field can't make us allocate gigabytes. */
    public static final int MAX_PAYLOAD = 16 * 1024 * 1024;

    private static final byte[] EMPTY = new byte[0];

    private RecordCodec() {
    }

    public static byte[] encode(Record r) {
        byte[] key = r.key().getBytes(StandardCharsets.UTF_8);
        byte[] value = r.op() == Op.PUT ? r.value() : EMPTY;
        long payloadLen = (long) MIN_PAYLOAD + key.length + value.length;
        if (payloadLen > MAX_PAYLOAD) {
            throw new IllegalArgumentException("record too large: " + payloadLen + " bytes");
        }
        ByteBuffer b = ByteBuffer.allocate(HEADER_BYTES + (int) payloadLen);
        b.putInt((int) payloadLen);
        b.putInt(0); // crc, filled in below
        b.put(r.op().code);
        b.putLong(r.seq());
        b.putInt(key.length);
        b.put(key);
        b.putInt(value.length);
        b.put(value);
        CRC32 crc = new CRC32();
        crc.update(b.array(), HEADER_BYTES, (int) payloadLen);
        b.putInt(4, (int) crc.getValue());
        return b.array();
    }

    /** Result of trying to read one frame at a position. */
    public sealed interface Decoded permits Ok, Torn, Corrupt {
    }

    /** A complete, checksum-valid record occupying {@code frameBytes} bytes. */
    public record Ok(Record record, int frameBytes) implements Decoded {
    }

    /** The bytes end before the frame does: what a write cut short by a crash looks like. */
    public record Torn(String reason) implements Decoded {
    }

    /** The frame is complete but wrong: bad length, bad checksum or bad structure. */
    public record Corrupt(String reason) implements Decoded {
    }

    /** Decodes the frame starting at {@code pos}, reading no further than {@code end}. */
    public static Decoded decode(byte[] buf, int pos, int end) {
        if (end - pos < HEADER_BYTES) {
            return new Torn("incomplete header");
        }
        ByteBuffer b = ByteBuffer.wrap(buf, pos, end - pos);
        int len = b.getInt();
        int storedCrc = b.getInt();
        if (len < MIN_PAYLOAD || len > MAX_PAYLOAD) {
            return new Corrupt("implausible length " + len);
        }
        if ((long) end - pos - HEADER_BYTES < len) {
            return new Torn("incomplete payload: need " + len + " bytes, have " + (end - pos - HEADER_BYTES));
        }
        CRC32 crc = new CRC32();
        crc.update(buf, pos + HEADER_BYTES, len);
        if ((int) crc.getValue() != storedCrc) {
            return new Corrupt("checksum mismatch");
        }
        Op op = Op.fromCode(b.get());
        if (op == null) {
            return new Corrupt("unknown op");
        }
        long seq = b.getLong();
        int keyLen = b.getInt();
        if (keyLen < 0 || keyLen > len - MIN_PAYLOAD) {
            return new Corrupt("bad key length " + keyLen);
        }
        byte[] key = new byte[keyLen];
        b.get(key);
        int valueLen = b.getInt();
        if (valueLen != len - MIN_PAYLOAD - keyLen) {
            return new Corrupt("bad value length " + valueLen);
        }
        if (op == Op.DELETE && valueLen != 0) {
            return new Corrupt("delete with a value");
        }
        byte[] value = null;
        if (op == Op.PUT) {
            value = new byte[valueLen];
            b.get(value);
        }
        return new Ok(new Record(op, seq, new String(key, StandardCharsets.UTF_8), value), HEADER_BYTES + len);
    }
}
