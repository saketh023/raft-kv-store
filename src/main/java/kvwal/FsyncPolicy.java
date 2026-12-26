package kvwal;

/** When a write is forced to stable storage before it is acknowledged. */
public enum FsyncPolicy {
    /**
     * Default. Each write is appended and fsynced while holding the store lock, so writes are
     * fully serialized and every acknowledged write is on disk. Simple and predictable; throughput
     * is bounded by fsync latency (one fsync per write).
     */
    PER_WRITE,

    /**
     * Same guarantee as PER_WRITE (no write is acknowledged before it is on disk), but writers
     * append without waiting for each other and one fsync covers every record appended so far.
     * A leader thread runs the fsync while the others wait, so N concurrent writers can share one
     * fsync. With a single writer this behaves like PER_WRITE.
     */
    GROUP_COMMIT,

    /**
     * No fsync. Writes reach the OS page cache only. They survive a process crash (including
     * SIGKILL) but not a power loss or kernel crash. Useful for benchmarks and tests.
     */
    NONE
}
