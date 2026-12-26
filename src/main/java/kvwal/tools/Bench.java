package kvwal.tools;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import kvwal.FsyncPolicy;
import kvwal.KvStore;

/**
 * Rough write-throughput comparison of the fsync policies.
 * Usage: Bench dir threads opsPerThread [policy ...]
 */
public final class Bench {
    public static void main(String[] args) throws Exception {
        Path base = Path.of(args[0]);
        int threads = Integer.parseInt(args[1]);
        int ops = Integer.parseInt(args[2]);
        List<FsyncPolicy> policies = new ArrayList<>();
        for (int i = 3; i < args.length; i++) {
            policies.add(FsyncPolicy.valueOf(args[i]));
        }
        if (policies.isEmpty()) {
            policies = List.of(FsyncPolicy.values());
        }
        byte[] value = new byte[100];
        for (FsyncPolicy p : policies) {
            Path dir = Files.createTempDirectory(base, "bench-" + p);
            try (KvStore store = KvStore.open(dir, new KvStore.Options().fsync(p).compactionThresholdBytes(Long.MAX_VALUE))) {
                List<Thread> ts = new ArrayList<>();
                long start = System.nanoTime();
                for (int t = 0; t < threads; t++) {
                    final int tid = t;
                    Thread th = new Thread(() -> {
                        try {
                            for (int i = 0; i < ops; i++) {
                                store.put("t" + tid + "-" + i, value);
                            }
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });
                    ts.add(th);
                    th.start();
                }
                for (Thread th : ts) {
                    th.join();
                }
                double secs = (System.nanoTime() - start) / 1e9;
                KvStore.Stats s = store.stats();
                System.out.printf("%-13s threads=%d writes=%d fsyncs=%d  %.0f writes/s  (%.1f writes per fsync)%n",
                        p, threads, s.writes(), s.fsyncs(), s.writes() / secs,
                        s.fsyncs() == 0 ? 0.0 : (double) s.writes() / s.fsyncs());
            }
        }
    }
}
