package kvwal.tools;

import java.io.PrintStream;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

import kvwal.FsyncPolicy;
import kvwal.KvStore;

/**
 * Child process for the crash test. Opens the store, prints READY, then writes forever from
 * {@code threads} threads until it is killed. Before each write it prints a TRY line and after
 * the write returns it prints an ACK line, flushing both, so the parent knows exactly which
 * writes were acknowledged and which single write per thread might have been in flight.
 *
 * <pre>
 *   TRY &lt;thread&gt; PUT &lt;key&gt; &lt;value&gt;   |   TRY &lt;thread&gt; DEL &lt;key&gt;
 *   ACK &lt;thread&gt;
 * </pre>
 *
 * Each thread owns its own keys, so per-key ordering is decided by one thread.
 *
 * <p>Usage: CrashWorker dir policy threads keysPerThread compactionThresholdBytes round
 */
public final class CrashWorker {
    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]);
        FsyncPolicy policy = FsyncPolicy.valueOf(args[1]);
        int threads = Integer.parseInt(args[2]);
        int keysPerThread = Integer.parseInt(args[3]);
        long threshold = Long.parseLong(args[4]);
        String round = args[5];

        PrintStream out = new PrintStream(new java.io.FileOutputStream(java.io.FileDescriptor.out), false, "UTF-8");
        KvStore store = KvStore.open(dir, new KvStore.Options().fsync(policy).compactionThresholdBytes(threshold));
        out.println("READY " + store.size());
        out.flush();

        CountDownLatch never = new CountDownLatch(1);
        for (int t = 0; t < threads; t++) {
            final int tid = t;
            Thread th = new Thread(() -> {
                try {
                    for (long i = 0; ; i++) {
                        String key = "t" + tid + "-k" + (i * 7919 % keysPerThread);
                        boolean del = i % 5 == 4;
                        String value = "r" + round + "-t" + tid + "-i" + i;
                        synchronized (out) {
                            out.println(del ? "TRY " + tid + " DEL " + key : "TRY " + tid + " PUT " + key + " " + value);
                            out.flush();
                        }
                        if (del) {
                            store.delete(key);
                        } else {
                            store.put(key, value);
                        }
                        synchronized (out) {
                            out.println("ACK " + tid);
                            out.flush();
                        }
                    }
                } catch (Throwable e) {
                    e.printStackTrace();
                    System.exit(3);
                }
            }, "writer-" + t);
            th.start();
        }
        never.await();
    }
}
