package kvwal.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;

import kvwal.raft.EventLog.Stage;
import org.junit.jupiter.api.Test;

class EventLogTest {
    @Test
    void levelsDecideWhatIsPrinted() {
        ByteArrayOutputStream normal = new ByteArrayOutputStream();
        try (EventLog log = new EventLog(3, RaftServer.LogLevel.NORMAL, new PrintStream(normal))) {
            log.info(Stage.ELECTION, () -> "won");
            log.detail(Stage.REPLICATE, () -> fail("must not even be built"));
        }
        assertTrue(normal.toString().strip().endsWith("[node 3] ELECTION  won"), normal::toString);

        ByteArrayOutputStream verbose = new ByteArrayOutputStream();
        try (EventLog log = new EventLog(3, RaftServer.LogLevel.VERBOSE, new PrintStream(verbose))) {
            log.detail(Stage.REPLICATE, () -> "heartbeat");
        }
        assertTrue(verbose.toString().contains("heartbeat"));
        EventLog.NONE.info(Stage.NODE, () -> fail("must not even be built"));
    }

    /** Selecting text in a Windows console does this. */
    @Test
    void blockedConsoleDoesNotHoldUpTheNode() {
        CountDownLatch never = new CountDownLatch(1);
        PrintStream stuck = new PrintStream(new OutputStream() {
            @Override
            public void write(int b) {
                try {
                    never.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            try (EventLog log = new EventLog(1, RaftServer.LogLevel.NORMAL, stuck)) {
                for (int i = 0; i < 30_000; i++) {
                    log.info(Stage.NODE, () -> "line");
                }
            }
        });
        never.countDown();
    }

    @Test
    void valuesAreShownSafely() {
        assertEquals("\"Zo\u00eb\"", Describe.value("Zo\u00eb".getBytes(StandardCharsets.UTF_8), 80));
        assertEquals("0xff00", Describe.value(new byte[] {(byte) 0xff, 0}, 80));
        assertEquals("\"a\\nb\\u001b[2J\\\"\"", Describe.text("a\nb\033[2J\"", 80));
        assertEquals("\"abc\"... (5 characters)", Describe.text("abcde", 3));
        assertEquals("(2 bytes)", Describe.entry(new LogEntry(1, 1, new byte[] {1, 2}), 80));
    }
}
