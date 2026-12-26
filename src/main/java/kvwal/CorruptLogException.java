package kvwal;

import java.io.IOException;

/** Thrown when on-disk data is damaged in a way recovery must not silently paper over. */
public class CorruptLogException extends IOException {
    private final long offset;

    public CorruptLogException(String message, long offset) {
        super(message + (offset >= 0 ? " (at byte " + offset + ")" : ""));
        this.offset = offset;
    }

    /** Byte offset of the damage, or -1 if not tied to one position. */
    public long offset() {
        return offset;
    }
}
