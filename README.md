# raft-kv-store

A replicated key-value store in plain Java 17. Several nodes keep identical copies of the data using
the [Raft](https://raft.github.io/) consensus algorithm, and each node makes its copy durable with a
write-ahead log (WAL). The cluster keeps working as long as a majority of its nodes is up.

- **Raft from scratch:** leader election with pre-vote, log replication, snapshots, linearizable reads
- **Durable:** checksummed write-ahead log, crash recovery, torn-write repair, atomic snapshots
- **Fault-tested:** a simulator replays random crashes, partitions and message loss from a seed
- **No runtime dependencies:** JUnit 5 for tests only

The storage engine also works on its own, [embedded in a single process](#single-node-use).

## Architecture

Every node runs the same code and holds a full copy of the data. One of them is elected leader, and
all reads and writes go through it. Every node connects to every other node over TCP.

```mermaid
flowchart TB
    client["Client<br/>KvClient or RaftCli"]

    subgraph cluster["Raft cluster"]
        n1["Node 1: LEADER<br/>localhost:7001"]
        n2["Node 2: follower<br/>localhost:7002"]
        n3["Node 3: follower<br/>localhost:7003"]
    end

    d1[("data/n1<br/>log, vote, snapshot")]
    d2[("data/n2<br/>log, vote, snapshot")]
    d3[("data/n3<br/>log, vote, snapshot")]

    client -->|"get, put, delete"| n1
    n1 <-->|"log entries, heartbeats, acks"| n2
    n1 <-->|"log entries, heartbeats, acks"| n3
    n2 <-.->|"votes during elections"| n3
    n1 --- d1
    n2 --- d2
    n3 --- d3
```

### Example: `put user:1 Ada`

The write is acknowledged as soon as two of the three nodes have it on disk. A slow or crashed third
node doesn't hold it up.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Node 1 (leader)
    participant F2 as Node 2 (follower)
    participant F3 as Node 3 (follower)

    C->>L: put user:1 = Ada
    L->>L: append to log, fsync
    par replicate
        L->>F2: AppendRequest (entry 2)
    and
        L->>F3: AppendRequest (entry 2)
    end
    F2->>F2: append to log, fsync
    F2-->>L: success
    Note over L: 2 of 3 nodes have entry 2, so it is committed
    L->>L: apply to the map
    L-->>C: OK
    F3->>F3: append to log, fsync
    F3-->>L: success
    L->>F2: next message says entry 2 is committed
    L->>F3: next message says entry 2 is committed
    Note over F2,F3: followers apply it to their maps
```

Entry 1 is an empty entry that every new leader writes first. If the client contacts a follower
instead, the follower replies with the leader's id and the client goes there.

### Example: the leader crashes

```mermaid
sequenceDiagram
    participant C as Client
    participant N1 as Node 1 (leader, term 1)
    participant N2 as Node 2
    participant N3 as Node 3

    N1->>N2: heartbeat
    N1->>N3: heartbeat
    Note over N1: crashes
    Note over N2: hears nothing for 0.5 to 1 s
    N2->>N3: pre-vote: could I win?
    N3-->>N2: yes
    N2->>N3: vote for me in term 2
    N3-->>N2: granted
    Note over N2: 2 of 3 votes, leader of term 2
    C->>N2: put user:2 = Grace
    N2->>N3: replicate
    N3-->>N2: success
    N2-->>C: OK
    Note over N1: restarts as a follower
    N2->>N1: the entries it missed, or a snapshot
```

A node only votes for a candidate whose log is at least as up to date as its own. Any two majorities
share a node, so the new leader always has every acknowledged write.

### Inside a node

```mermaid
flowchart LR
    net["TcpTransport<br/>peers and clients"]
    server["RaftServer<br/>one event loop thread"]
    core["RaftCore<br/>the Raft algorithm"]
    disk["DiskStorage<br/>vote and snapshot files"]
    wal["WriteAheadLog<br/>raft.log"]
    sm["KvStateMachine<br/>the key-value map"]

    net <-->|"messages, requests"| server
    server <-->|"events in, actions out"| core
    core -->|"persist first"| disk
    disk --> wal
    server -->|"apply committed entries"| sm
```

`RaftCore` has no threads, clocks or sockets of its own, which is what makes it possible to test it
deterministically. The event loop handles all waiting requests together, so concurrent writes share
one fsync.

## Quick start

You need JDK 17 or newer and Maven.

    mvn -q compile

Start three nodes, each in its own terminal. The member list must be the same everywhere:

    java -cp target/classes kvwal.tools.RaftNode 1 data/n1 "1=localhost:7001,2=localhost:7002,3=localhost:7003"
    java -cp target/classes kvwal.tools.RaftNode 2 data/n2 "1=localhost:7001,2=localhost:7002,3=localhost:7003"
    java -cp target/classes kvwal.tools.RaftNode 3 data/n3 "1=localhost:7001,2=localhost:7002,3=localhost:7003"

Use the cluster from a fourth terminal:

    java -cp target/classes kvwal.tools.RaftCli "1=localhost:7001,2=localhost:7002,3=localhost:7003" put user:1 Ada
    java -cp target/classes kvwal.tools.RaftCli "1=localhost:7001,2=localhost:7002,3=localhost:7003" get user:1
    java -cp target/classes kvwal.tools.RaftCli "1=localhost:7001,2=localhost:7002,3=localhost:7003" status

The other command is `delete <key>`. To see a failover, find the leader with `status`, stop it with
Ctrl+C, and run `get` again. Start it again with the same command and it catches up.

### What a node prints

Each node reports what it is doing: connections, elections, client requests, and each entry's way
through the cluster. This is leader node 3 handling `put user:9 Grace`:

```text
17:55:04.723 [node 3] CLIENT    client asks: PUT "user:9" = "Grace"; adding it to my log as entry 5
17:55:04.726 [node 3] STORE     log is safely on disk up to entry 5
17:55:04.726 [node 3] REPLICATE sending entry 5 to node 1
17:55:04.727 [node 3] REPLICATE sending entry 5 to node 2
17:55:04.731 [node 3] REPLICATE node 2 has stored everything up to entry 5
17:55:04.731 [node 3] REPLICATE entry 5 stored by at least 2 of 3 nodes: committed
17:55:04.731 [node 3] STORE     applied entry 5: PUT "user:9" = "Grace"
17:55:04.732 [node 3] CLIENT    answered the client: entry 5 is done
```

And follower node 2 receiving it:

```text
17:55:04.727 [node 2] REPLICATE received entry 5 from leader node 3: PUT "user:9" = "Grace"
17:55:04.730 [node 2] STORE     log is safely on disk up to entry 5
17:55:04.789 [node 2] REPLICATE leader node 3 says entry 5 committed
17:55:04.790 [node 2] STORE     applied entry 5: PUT "user:9" = "Grace"
```

Add `verbose` to the end of the `RaftNode` command to see heartbeats too, or `off` for silence.
From Java, use `RaftServer.Options.logLevel`; the default there is off.

### Looking at the stored data

Each node's directory has plain-text copies of its files that you can open in any editor:

| File | Contents |
|---|---|
| `raft.log.txt` | Every entry in the node's log, one per line |
| `raft.snapshot.txt` | All keys and values as of the last snapshot, if there is one |

```text
INDEX    TERM   ENTRY
4        2      (empty entry: marks the start of term 2)
5        2      PUT "user:9" = "Grace"
6        3      (empty entry: marks the start of term 3)
7        3      DELETE "user:9"
```

They are for reading only. The node uses the binary files, whose checksums let it detect damage
after a crash, and rewrites the text files from them when it starts. The last entries may not be
committed yet, and long values are shortened. A node takes a snapshot when its log passes 16 MB.

### From Java

```java
Map<Integer, InetSocketAddress> members = Map.of(
        1, new InetSocketAddress("localhost", 7001),
        2, new InetSocketAddress("localhost", 7002),
        3, new InetSocketAddress("localhost", 7003));

try (KvClient client = new KvClient(members)) {
    client.put("user:1", "Ada");
    String name = client.getString("user:1"); // "Ada"
    client.delete("user:1");
}
```

## Guarantees

- **Durability:** an acknowledged write is on the disks of a majority of nodes.
- **Availability:** the cluster works while a majority is up. Without one, reads and writes fail
  rather than return wrong answers.
- **Linearizability:** a read sees every write that was acknowledged before the read started.
- **Safe retries:** `KvClient` finds the leader and retries by itself. A retried write takes effect
  at most once.

| Nodes | Majority | Failures survived |
|---|---|---|
| 1 | 1 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |

## Limits

- Membership is fixed. Nodes can't be added or removed while keeping the data.
- There is no authentication or encryption. Use a trusted network only.
- Never restart a node with an empty directory in place of one it lost. It has forgotten its votes,
  so acknowledged writes could be lost.
- Damage at the very end of a node's log is treated as a torn write and dropped, even if those
  entries had been acknowledged.
- The whole map is held in memory. A snapshot is written and sent in one piece, up to 512 MB, and
  the node does nothing else while it writes one.
- A key and its value can take up to about 4 MB together.

## Tests

    mvn test

The suite takes about 40 seconds, because some tests kill and restart real processes and nodes.

- `RaftCoreTest` runs 400 simulated clusters with lost, duplicated and delayed messages, partitions
  and crashes. It checks throughout that there is one leader per term, that all nodes apply the same
  entries, and that no read is stale.
- `RaftServerTest` runs three real nodes and stops leaders while clients are writing.
- `DiskStorageTest` covers recovery of a node's files, including crashes halfway through a snapshot.
- `CrashRecoveryTest` kills a process while it writes to the single-node store and checks that no
  acknowledged write is lost.

## Single-node use

`KvStore` is the original embedded store: the same write-ahead log, without Raft or a network.

```java
try (KvStore store = KvStore.open(Path.of("data"),
        new KvStore.Options().fsync(FsyncPolicy.GROUP_COMMIT))) {
    store.put("user:1", "Ada");
    String name = store.getString("user:1");
}
```

| Fsync policy | Behavior |
|---|---|
| `PER_WRITE` (default) | One fsync per write |
| `GROUP_COMMIT` | Concurrent writers share an fsync, with the same durability |
| `NONE` | No fsync per write. Survives a process crash, but not a power loss |

To compare them, with 8 threads making 1000 writes each and temporary files under `target`:

    java -cp target/classes kvwal.tools.Bench target 8 1000

## Code layout

Everything is under `src/main/java/kvwal`.

| Path | What it is |
|---|---|
| `raft/RaftCore` | The consensus algorithm |
| `raft/RaftLog`, `raft/DiskStorage` | The replicated log in memory and on disk |
| `raft/KvStateMachine` | The replicated map, with detection of repeated requests |
| `raft/RaftServer`, `raft/TcpTransport` | A running node and its network connections |
| `raft/KvClient` | The client |
| `raft/EventLog`, `raft/ReadableFiles` | Console output, and the plain-text copies of the data |
| `WriteAheadLog`, `RecordCodec` | The log file and its record format |
| `KvStore`, `Snapshot` | The single-node store |
| `tools/RaftNode`, `tools/RaftCli` | Command-line node and client |
| `tools/Bench`, `tools/CrashWorker` | Benchmark, and the process the crash test kills |

File formats and design trade-offs are described in the class comments.

![Running a 4 node cluster](screensnip.png)
*Running a 4 node cluster with some key value pairs added*