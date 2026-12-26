package kvwal;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/** File-system helpers for crash-safe file replacement. */
public final class Fs {
    private Fs() {
    }

    /**
     * Makes a rename or file creation in {@code dir} durable. On Linux a new directory entry is not
     * guaranteed to survive a power loss until the directory itself is fsynced.
     */
    public static void fsyncDir(Path dir) throws IOException {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException e) {
            // Some platforms (Windows) can't open a directory for fsync. Nothing more we can do there.
            if (!System.getProperty("os.name", "").toLowerCase().contains("win")) {
                throw e;
            }
        }
    }

    /** Atomically replaces {@code target} with the already-fsynced {@code tmp}, then fsyncs the directory. */
    public static void atomicReplace(Path tmp, Path target) throws IOException {
        Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        fsyncDir(target.toAbsolutePath().getParent());
    }

    public static Path tmpSibling(Path p) {
        return p.resolveSibling(p.getFileName() + ".tmp");
    }
}
