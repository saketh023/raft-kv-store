package kvwal;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class RecordCodecTest {

    private static RecordCodec.Decoded decodeAll(byte[] b) {
        return RecordCodec.decode(b, 0, b.length);
    }

    @Test
    void putRoundTrips() {
        Record r = Record.put(42, "user:1", "hello".getBytes(StandardCharsets.UTF_8));
        byte[] frame = RecordCodec.encode(r);
        RecordCodec.Ok ok = assertInstanceOf(RecordCodec.Ok.class, decodeAll(frame));
        assertEquals(r, ok.record());
        assertEquals(frame.length, ok.frameBytes());
    }

    @Test
    void deleteRoundTrips() {
        Record r = Record.delete(7, "gone");
        RecordCodec.Ok ok = assertInstanceOf(RecordCodec.Ok.class, decodeAll(RecordCodec.encode(r)));
        assertEquals(r, ok.record());
        assertNull(ok.record().value());
    }

    @Test
    void emptyKeyEmptyValueAndUnicodeRoundTrip() {
        for (Record r : new Record[] {
                Record.put(1, "", new byte[0]),
                Record.put(2, "ключ-鍵-🔑", new byte[] {0, -1, 127, -128}),
        }) {
            assertEquals(r, ((RecordCodec.Ok) decodeAll(RecordCodec.encode(r))).record());
        }
    }

    @Test
    void layoutIsLengthThenCrcThenPayload() {
        byte[] frame = RecordCodec.encode(Record.put(1, "k", new byte[] {9}));
        ByteBuffer b = ByteBuffer.wrap(frame);
        assertEquals(frame.length - RecordCodec.HEADER_BYTES, b.getInt(0));
        assertEquals(Op.PUT.code, frame[8]);
        assertEquals(1L, b.getLong(9));
    }

    @Test
    void everyTruncationIsReportedAsTorn() {
        byte[] frame = RecordCodec.encode(Record.put(3, "key", "value".getBytes(StandardCharsets.UTF_8)));
        for (int cut = 0; cut < frame.length; cut++) {
            RecordCodec.Decoded d = RecordCodec.decode(frame, 0, cut);
            assertInstanceOf(RecordCodec.Torn.class, d, "cut at " + cut);
        }
    }

    @Test
    void everySingleBitFlipIsDetected() {
        byte[] frame = RecordCodec.encode(Record.put(3, "key", "value".getBytes(StandardCharsets.UTF_8)));
        for (int i = 0; i < frame.length; i++) {
            for (int bit = 0; bit < 8; bit++) {
                byte[] copy = frame.clone();
                copy[i] ^= (byte) (1 << bit);
                RecordCodec.Decoded d = decodeAll(copy);
                assertFalse(d instanceof RecordCodec.Ok, "flip of byte " + i + " bit " + bit + " went undetected");
            }
        }
    }

    @Test
    void implausibleLengthIsCorruptNotAHugeAllocation() {
        byte[] frame = RecordCodec.encode(Record.put(3, "k", new byte[1]));
        ByteBuffer.wrap(frame).putInt(0, Integer.MAX_VALUE);
        assertInstanceOf(RecordCodec.Corrupt.class, decodeAll(frame));
        ByteBuffer.wrap(frame).putInt(0, -5);
        assertInstanceOf(RecordCodec.Corrupt.class, decodeAll(frame));
    }

    @Test
    void oversizedRecordIsRejectedAtWriteTime() {
        assertThrows(IllegalArgumentException.class,
                () -> RecordCodec.encode(Record.put(1, "k", new byte[RecordCodec.MAX_PAYLOAD])));
    }
}
