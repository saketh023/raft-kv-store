package kvwal.raft;

import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Plain-text copies of a node's files, for people to open: {@code raft.log.txt} always shows the
 * same entries as {@code raft.log}, and {@code raft.snapshot.txt} the contents of the snapshot.
 *
 * <p>They are never read back. Recovery needs the checksums in the binary files, so these are
 * rewritten from them at every start, and trouble writing them doesn't stop the node.
 */
final class ReadableFiles implements Closeable {
    static final String LOG_FILE = "raft.log.txt";
    static final String SNAPSHOT_FILE = "raft.snapshot.txt";

    private final Path logPath;
    private final Path snapshotPath;
    private FileChannel log; // null after a failure
    private long written;
    private final ByteArrayOutputStream waiting = new ByteArrayOutputStream();
    /** Where each entry's line starts, so a replaced tail can be cut off. */
    private final List<Long> starts = new ArrayList<>();

    ReadableFiles(Path dir) {
        logPath = dir.resolve(LOG_FILE);
        snapshotPath = dir.resolve(SNAPSHOT_FILE);
        try {
            log = FileChannel.open(logPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        } catch (IOException e) {
            giveUp(e);
        }
    }

    /** Starts both files over. */
    void reset(RaftSnapshot snapshot, List<LogEntry> entries) {
        writeSnapshot(snapshot);
        if (log == null) {
            return;
        }
        try {
            log.truncate(0);
        } catch (IOException e) {
            giveUp(e);
            return;
        }
        written = 0;
        waiting.reset();
        starts.clear();
        add("# The Raft log of this node, in readable form. The node itself uses raft.log; editing this\n"
                + "# file changes nothing. The last entries may not be committed yet.\n");
        if (snapshot.index() > 0) {
            add("# Entries 1-" + snapshot.index() + " were compacted. Their result is in " + SNAPSHOT_FILE + ".\n");
        }
        add(String.format("\n%-8s %-6s %s\n", "INDEX", "TERM", "ENTRY"));
        entries.forEach(this::append);
        flush();
    }

    void append(LogEntry e) {
        if (log == null) {
            return;
        }
        starts.add(written + waiting.size());
        add(String.format("%-8d %-6d %s\n", e.index(), e.term(), Describe.entry(e, Describe.LONG)));
    }

    /** Removes the entry at this position (0 = first after the snapshot) and all later ones. */
    void truncateFrom(int position) {
        flush();
        if (log == null) {
            return;
        }
        try {
            written = starts.get(position);
            log.truncate(written);
            starts.subList(position, starts.size()).clear();
        } catch (IOException e) {
            giveUp(e);
        }
    }

    void flush() {
        if (log == null || waiting.size() == 0) {
            return;
        }
        try {
            ByteBuffer b = ByteBuffer.wrap(waiting.toByteArray());
            while (b.hasRemaining()) {
                written += log.write(b, written);
            }
            waiting.reset();
        } catch (IOException e) {
            giveUp(e);
        }
    }

    private void add(String s) {
        waiting.writeBytes(s.getBytes(StandardCharsets.UTF_8));
    }

    private void writeSnapshot(RaftSnapshot s) {
        try {
            if (s.index() == 0) {
                Files.deleteIfExists(snapshotPath);
                return;
            }
            try (BufferedWriter w = Files.newBufferedWriter(snapshotPath)) {
                w.write(String.format("# The data after log entry %d (term %d), in readable form.\n", s.index(), s.term()));
                w.write(String.format("# Later changes are in %s. Editing this file changes nothing.\n\n", LOG_FILE));
                KvStateMachine m = new KvStateMachine();
                try {
                    m.restore(s.data());
                } catch (RuntimeException e) {
                    w.write("(" + s.data().length + " bytes)");
                    return;
                }
                for (Map.Entry<String, byte[]> e : new TreeMap<>(m.contents()).entrySet()) {
                    w.write(String.format("%s = %s\n", Describe.text(e.getKey(), Describe.LONG),
                            Describe.value(e.getValue(), Describe.LONG)));
                }
            }
        } catch (IOException e) {
            System.err.println("raft: could not write " + snapshotPath + ": " + e);
        }
    }

    private void giveUp(IOException e) {
        System.err.println("raft: no longer updating " + logPath + " until the next start: " + e);
        close();
    }

    @Override
    public void close() {
        if (log != null) {
            try {
                log.close();
            } catch (IOException e) {
                // Only a convenience copy.
            }
            log = null;
        }
    }
}
