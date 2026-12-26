package kvwal.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.List;

import org.junit.jupiter.api.Test;

class KvStateMachineTest {
    private static byte[] put(String client, long request, String key, String value) {
        return new KvCommand(client, request, key, value.getBytes()).encode();
    }

    @Test
    void retriedWriteDoesNotUndoANewerOneEvenAfterASnapshot() {
        KvStateMachine a = new KvStateMachine();
        a.apply(put("alice", 1, "k", "old"));
        a.apply(put("bob", 1, "k", "new"));
        a.apply(put("alice", 1, "k", "old"));
        assertEquals("new", new String(a.get("k")));

        KvStateMachine b = new KvStateMachine();
        b.apply(put("carol", 1, "gone", "x"));
        b.restore(a.snapshot());
        b.apply(put("alice", 1, "k", "old"));
        assertEquals("new", new String(b.get("k")));
        assertNull(b.get("gone"));
        b.apply(new KvCommand("alice", 2, "k", null).encode());
        assertEquals(0, b.size());
    }

    @Test
    void messagesSurviveTheWire() throws IOException {
        roundTrip(new Message.VoteRequest(1, 2, 3, true, 4, 5));
        roundTrip(new Message.VoteResponse(1, 2, 3, false, true));
        roundTrip(new Message.AppendResponse(1, 2, 3, true, 4, 5));
        Message.AppendRequest a = (Message.AppendRequest) Wire.decode(Wire.encode(new Message.AppendRequest(
                1, 2, 3, 4, 2, List.of(new LogEntry(5, 2, new byte[0]), new LogEntry(6, 3, new byte[] {7})), 8, 9)));
        assertEquals("[5@2(0B), 6@3(1B)]", a.entries().toString());
        assertEquals(List.of(4L, 2L, 8L, 9L), List.of(a.prevIndex(), a.prevTerm(), a.leaderCommit(), a.round()));
        Message.SnapshotRequest s = (Message.SnapshotRequest) Wire.decode(Wire.encode(
                new Message.SnapshotRequest(1, 2, 3, new RaftSnapshot(4, 5, new byte[] {6}), 7)));
        assertEquals("snapshot 4@5(1B)", s.snapshot().toString());
        assertEquals(7, s.round());
    }

    private static void roundTrip(Message m) throws IOException {
        assertEquals(m, Wire.decode(Wire.encode(m)));
    }
}
