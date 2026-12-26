package kvwal.raft;

import java.io.Closeable;
import java.io.PrintStream;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Tells a person watching the console what a node is doing, one line per step.
 *
 * <p>A background thread does the printing, and lines are dropped if it can't keep up. A console
 * can block for as long as it likes (on Windows, selecting text pauses it), and a leader that
 * waited for it would miss its heartbeats and be replaced.
 */
final class EventLog implements Closeable {
    enum Stage { NODE, NETWORK, ELECTION, CLIENT, REPLICATE, STORE, SNAPSHOT }

    static final EventLog NONE = new EventLog(0, RaftServer.LogLevel.OFF, null);

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final int QUEUE = 10_000;
    private static final long CLOSE_TIMEOUT_MS = 1_000;

    private final int id;
    private final RaftServer.LogLevel level;
    private final PrintStream out;
    private final BlockingQueue<String> lines = new ArrayBlockingQueue<>(QUEUE);
    private final AtomicLong dropped = new AtomicLong();
    private final Thread printer;
    private volatile boolean closed;

    EventLog(int id, RaftServer.LogLevel level, PrintStream out) {
        this.id = id;
        this.level = level;
        this.out = out;
        if (level == RaftServer.LogLevel.OFF) {
            printer = null;
        } else {
            printer = new Thread(this::print, "raft-" + id + "-log");
            printer.setDaemon(true);
            printer.start();
        }
    }

    /** A step worth seeing. The message is only built if it will be printed. */
    void info(Stage stage, Supplier<String> message) {
        if (level != RaftServer.LogLevel.OFF) {
            add(stage, message.get());
        }
    }

    /** Something that repeats all the time, such as a heartbeat. */
    void detail(Stage stage, Supplier<String> message) {
        if (level == RaftServer.LogLevel.VERBOSE) {
            add(stage, message.get());
        }
    }

    /** {@link #info} the first time something happens, {@link #detail} for repeats. */
    void log(boolean first, Stage stage, Supplier<String> message) {
        if (first) {
            info(stage, message);
        } else {
            detail(stage, message);
        }
    }

    private void add(Stage stage, String message) {
        if (!lines.offer(String.format("%s [node %d] %-9s %s", LocalTime.now().format(TIME), id, stage, message))) {
            dropped.incrementAndGet();
        }
    }

    private void print() {
        List<String> batch = new ArrayList<>();
        try {
            while (!closed || !lines.isEmpty()) {
                batch.add(lines.take());
                lines.drainTo(batch, 200);
                long lost = dropped.getAndSet(0);
                if (lost > 0) {
                    batch.add("... " + lost + " log lines skipped, the console could not keep up");
                }
                out.println(String.join(System.lineSeparator(), batch));
                out.flush();
                batch.clear();
            }
        } catch (InterruptedException e) {
            // close() found nothing left to print.
        }
    }

    /** Prints what is waiting, but doesn't wait long for a blocked console. */
    @Override
    public void close() {
        if (printer == null) {
            return;
        }
        closed = true;
        try {
            long deadline = System.nanoTime() + CLOSE_TIMEOUT_MS * 1_000_000;
            while (printer.isAlive() && System.nanoTime() < deadline) {
                if (lines.isEmpty() && printer.getState() == Thread.State.WAITING) {
                    printer.interrupt();
                }
                printer.join(10);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
