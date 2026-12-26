package kvwal;

/** What recovery does when it finds a bad record that is followed by valid records. */
public enum RecoveryMode {
    /**
     * Default. A bad record at the tail (nothing valid after it) is a torn write and is truncated.
     * A bad record in the middle of the log means real corruption; truncating would silently drop
     * writes that were acknowledged, so open() fails with {@link CorruptLogException} instead.
     */
    STRICT,

    /** Keep the valid prefix and truncate everything from the first bad record, even mid-log. */
    TRUNCATE_AT_FIRST_ERROR
}
