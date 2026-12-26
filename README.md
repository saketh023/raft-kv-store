# kv-wal

A small key-value store in plain Java 17 with a write-ahead log, crash recovery and snapshots.
Use it embedded in one process, or replicated across several nodes with Raft consensus.
No runtime dependencies; JUnit 5 for tests.

## Build and test

    mvn test

The crash test starts child JVMs and kills them with SIGKILL, and the cluster test
stops and restarts real nodes, so the full suite takes about 40 seconds.

## Use on a single node

```java
try (KvStore store = KvStore.open(Path.of("data"),
        new KvStore.Options().fsync(FsyncPolicy.GROUP_COMMIT))) {
    store.put("user:1", "Ada");
    String name = store.getString("user:1");
    store.delete("user:1");
}
```

## Run a cluster

Start each node in its own terminal, with the same member list everywhere:

    mvn -q compile
    java -cp target/classes kvwal.tools.RaftNode 1 data/n1 "1=localhost:7001,2=localhost:7002,3=localhost:7003"
    java -cp target/classes kvwal.tools.RaftNode 2 data/n2 "1=localhost:7001,2=localhost:7002,3=localhost:7003"
    java -cp target/classes kvwal.tools.RaftNode 3 data/n3 "1=localhost:7001,2=localhost:7002,3=localhost:7003"

Then, from another terminal:

    java -cp target/classes kvwal.tools.RaftCli "1=localhost:7001,2=localhost:7002,3=localhost:7003" put user:1 Ada
    java -cp target/classes kvwal.tools.RaftCli "1=localhost:7001,2=localhost:7002,3=localhost:7003" get user:1
    java -cp target/classes kvwal.tools.RaftCli "1=localhost:7001,2=localhost:7002,3=localhost:7003" status

Or from Java:

```java
try (KvClient client = new KvClient(Map.of(
        1, new InetSocketAddress("localhost", 7001),
        2, new InetSocketAddress("localhost", 7002),
        3, new InetSocketAddress("localhost", 7003)))) {
    client.put("user:1", "Ada");
    String name = client.getString("user:1");
}
```

### What the cluster guarantees

- A write is acknowledged once a majority of nodes has fsynced it. Three nodes survive the loss of
  one, five the loss of two. Without a majority, reads and writes fail.
- Reads and writes are linearizable: a read sees every write acknowledged before it started.
- `KvClient` finds the leader and retries. A retried write takes effect at most once.

### Limits

- Membership is fixed. Nodes can't be added or removed while keeping the data.
- There is no authentication or encryption. Use a trusted network only.
- Never restart a node with an empty directory in place of one it lost. It has forgotten its votes,
  so acknowledged writes could be lost.
- Damage at the very end of a node's log is treated as a torn write and dropped, even if those
  entries had been acknowledged.
- The whole map is held in memory and a snapshot is written and sent in one piece, up to 512 MB. The
  node does nothing else while it writes one.

## Benchmark

    mvn -q compile
    java -cp target/classes kvwal.tools.Bench /tmp 8 1000

## Layout

- `KvStore` - the store: write path, group commit, compaction, recovery on open
- `WriteAheadLog` - append, fsync, and recovery with torn-tail repair
- `RecordCodec` - frame format: length, CRC32, payload
- `Snapshot` - full map dump with a CRC32 trailer, written atomically
- `raft/RaftCore` - the consensus algorithm, with no threads, clocks or sockets
- `raft/DiskStorage` - its log (a `WriteAheadLog`), vote and snapshot on disk
- `raft/KvStateMachine` - the replicated map, with duplicate detection
- `raft/RaftServer`, `raft/TcpTransport` - a running node
- `raft/KvClient` - the client
- `tools/RaftNode`, `tools/RaftCli` - command-line node and client
- `tools/CrashWorker` - child process used by the crash test
- `tools/Bench` - throughput comparison of the fsync policies
- `SimCluster` (tests) - a simulated cluster with message loss, partitions and crashes, replayable from a seed

The file formats and trade-offs are described in the class comments.
