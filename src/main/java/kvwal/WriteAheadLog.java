package kvwal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.Consumer;

/**
 * An append-only file of {@link RecordCodec} frames behind an 8-byte header (magic + version).
 *
 * <p>This class only knows about bytes on disk: appending, forcing and recovering. It is not
 * thread-safe on its own except that {@link #force()} may run concurrently with {@link #append};
 * {@link KvStore} provides the locking.
 */
public final class WriteAheadLog implements AutoCloseable {
    static final int MAGIC = 0x4B56574C; // "KVWL"
    static final int VERSION = 1;
    public static final int FILE_HEADER_BYTES = 8;

    /** What recovery found and did. */
    public record RecoveryReport(int recordsRead, long validBytes, long truncatedBytes, String truncationReason) {
        public boolean truncated() {
            return truncatedBytes > 0;
        }
    }

    private final Path path;
    private final FileChannel channel;
    private long writePos;
    private final RecoveryReport recovery;

    private WriteAheadLog(Path path, FileChannel channel, long writePos, RecoveryReport recovery) {
        this.path = path;
        this.channel = channel;
        this.writePos = writePos;
        this.recovery = recovery;
    }

    /**
     * Creates an empty log at {@code path}, replacing any existing file atomically: the header is
     * written to a temp file, fsynced, and renamed into place, so a crash can never leave a log
     * with a half-written header.
     */
    public static void createEmpty(Path path) throws IOException {
        Path tmp = Fs.tmpSibling(path);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer h = ByteBuffer.allocate(FILE_HEADER_BYTES).putInt(MAGIC).putInt(VERSION).flip();
            while (h.hasRemaining()) {
                ch.write(h);
            }
            ch.force(true);
        }
        Fs.atomicReplace(tmp, path);
    }

    /**
     * Opens the log (creating it if missing), replays every valid record into {@code replay} in
     * order, and repairs a torn tail by truncating it.
     *
     * <p>Recovery reads frames until the first one that is torn, corrupt, or out of sequence. It
     * then looks for any valid frame after that point. If there is none, the bad bytes are a torn
     * or damaged tail (the expected result of a crash mid-write) and are truncated. If there is
     * one, the damage is in the middle of the log: in {@link RecoveryMode#STRICT} that is an error,
     * because truncating would drop records that were written and acknowledged after the damage.
     */
    public static WriteAheadLog open(Path path, RecoveryMode mode, Consumer<Record> replay) throws IOException {
        if (!Files.exists(path)) {
            createEmpty(path);
        }
        FileChannel ch = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            long size = ch.size();
            if (size > Integer.MAX_VALUE - 16) {
                throw new IOException("log too large to recover in memory: " + size + " bytes");
            }
            byte[] buf = new byte[(int) size];
            ByteBuffer bb = ByteBuffer.wrap(buf);
            while (bb.hasRemaining()) {
                if (ch.read(bb, bb.position()) < 0) {
                    throw new IOException("unexpected end of file while reading " + path);
                }
            }
            checkHeader(buf);

            int pos = FILE_HEADER_BYTES;
            int end = buf.length;
            int count = 0;
            long prevSeq = Long.MIN_VALUE;
            String badReason = null;
            while (pos < end) {
                RecordCodec.Decoded d = RecordCodec.decode(buf, pos, end);
                if (d instanceof RecordCodec.Ok ok && ok.record().seq() > prevSeq) {
                    replay.accept(ok.record());
                    prevSeq = ok.record().seq();
                    pos += ok.frameBytes();
                    count++;
                    continue;
                }
                // (if/else rather than a pattern switch so the code builds on Java 17)
                if (d instanceof RecordCodec.Ok ok) {
                    badReason = "sequence number went backwards (" + ok.record().seq() + " after " + prevSeq + ")";
                } else if (d instanceof RecordCodec.Torn t) {
                    badReason = "torn record: " + t.reason();
                } else {
                    badReason = "corrupt record: " + ((RecordCodec.Corrupt) d).reason();
                }
                break;
            }

            long truncated = 0;
            if (pos < end) {
                boolean validRecordFollows = hasValidFrameAfter(buf, pos + 1, end, prevSeq);
                if (validRecordFollows && mode == RecoveryMode.STRICT) {
                    throw new CorruptLogException("log is damaged before its end (" + badReason
                            + "); refusing to truncate acknowledged records", pos);
                }
                truncated = end - pos;
                ch.truncate(pos);
                ch.force(true);
                if (validRecordFollows) {
                    badReason += "; dropped valid records after it (TRUNCATE_AT_FIRST_ERROR)";
                }
            }
            return new WriteAheadLog(path, ch, pos, new RecoveryReport(count, pos, truncated, badReason));
        } catch (IOException | RuntimeException e) {
            ch.close();
            throw e;
        }
    }

    private static void checkHeader(byte[] buf) throws CorruptLogException {
        if (buf.length < FILE_HEADER_BYTES) {
            throw new CorruptLogException("log file shorter than its header", 0);
        }
        ByteBuffer h = ByteBuffer.wrap(buf, 0, FILE_HEADER_BYTES);
        int magic = h.getInt();
        int version = h.getInt();
        if (magic != MAGIC) {
            throw new CorruptLogException("not a log file (bad magic)", 0);
        }
        if (version != VERSION) {
            throw new CorruptLogException("unsupported log version " + version, 4);
        }
    }

    /**
     * Scans byte by byte for a checksum-valid frame whose sequence number continues the log.
     * Only used on the error path. A random match needs a plausible length that fits in the file,
     * a matching CRC32 and a well-formed payload, so false positives are vanishingly unlikely.
     */
    private static boolean hasValidFrameAfter(byte[] buf, int from, int end, long prevSeq) {
        for (int q = from; q + RecordCodec.HEADER_BYTES + RecordCodec.MIN_PAYLOAD <= end; q++) {
            if (RecordCodec.decode(buf, q, end) instanceof RecordCodec.Ok ok && ok.record().seq() > prevSeq) {
                return true;
            }
        }
        return false;
    }

    /**
     * Appends one record with a single positional write (looping only if the OS writes partially)
     * and returns the log size after it. Does not fsync.
     */
    public long append(Record r) throws IOException {
        ByteBuffer frame = ByteBuffer.wrap(RecordCodec.encode(r));
        long pos = writePos;
        while (frame.hasRemaining()) {
            pos += channel.write(frame, pos);
        }
        writePos = pos;
        return pos;
    }

    /**
     * fsyncs the file. Uses force(true) because appending changes the file length, which is
     * metadata; fdatasync-style force(false) is only safe for preallocated files.
     */
    public void force() throws IOException {
        channel.force(true);
    }

    /**
     * Drops everything from byte {@code size} on, which must be a record boundary. Forced before
     * returning: otherwise a crash could leave new records written over part of the old tail with
     * valid old records after them, which recovery would report as mid-log corruption.
     */
    public void truncateTo(long size) throws IOException {
        if (size < FILE_HEADER_BYTES || size > writePos) {
            throw new IllegalArgumentException("cannot truncate a " + writePos + " byte log to " + size);
        }
        channel.truncate(size);
        channel.force(true);
        writePos = size;
    }

    public long size() {
        return writePos;
    }

    public Path path() {
        return path;
    }

    public RecoveryReport recovery() {
        return recovery;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
