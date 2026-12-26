# kv-wal

A small key-value store in plain Java 17 with a write-ahead log, crash recovery and snapshots.
No runtime dependencies; JUnit 5 for tests.

## Build and test

    mvn test

The crash test starts child JVMs and kills them with SIGKILL, so the full suite takes about 15 seconds.

## Use

```java
try (KvStore store = KvStore.open(Path.of("data"),
        new KvStore.Options().fsync(FsyncPolicy.GROUP_COMMIT))) {
    store.put("user:1", "Ada");
    String name = store.getString("user:1");
    store.delete("user:1");
}
```

## Benchmark

    mvn -q compile
    java -cp target/classes kvwal.tools.Bench /tmp 8 1000

## Layout

- `KvStore` - the store: write path, group commit, compaction, recovery on open
- `WriteAheadLog` - append, fsync, and recovery with torn-tail repair
- `RecordCodec` - frame format: length, CRC32, payload
- `Snapshot` - full map dump with a CRC32 trailer, written atomically
- `tools/CrashWorker` - child process used by the crash test
- `tools/Bench` - throughput comparison of the fsync policies

See the design doc for the format, durability guarantees and trade-offs.
