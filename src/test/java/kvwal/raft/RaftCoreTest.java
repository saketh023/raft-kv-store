package kvwal.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;

import kvwal.raft.Message.AppendRequest;
import kvwal.raft.Message.AppendResponse;
import kvwal.raft.Message.VoteRequest;
import kvwal.raft.Message.VoteResponse;
import org.junit.jupiter.api.Test;

class RaftCoreTest {
    private static byte[] cmd(int i) {
        return new byte[] {1, (byte) (i >> 16), (byte) (i >> 8), (byte) i};
    }

    // ------------------------------------------------------------- randomized

    /** Random faults of every kind, over many seeds. SimCluster checks safety throughout. */
    @Test
    void staysSafeUnderRandomFaultsAndRecovers() throws Exception {
        int committed = 0;
        int reads = 0;
        int snapshots = 0;
        long terms = 0;
        for (long seed = 1; seed <= 400; seed++) {
            try {
                SimCluster c = new SimCluster(seed % 3 == 0 ? 5 : 3, seed);
                chaos(c);
                c.assertRecovers();
                committed += c.history.size();
                reads += c.readsServed;
                snapshots += c.snapshotsInstalled;
                terms += c.leader().core.term();
            } catch (Throwable t) {
                throw new AssertionError("failed with seed " + seed, t);
            }
        }
        System.out.printf("raft simulation: 400 runs, %d entries committed, %d reads, %d snapshot restores, %d terms%n",
                committed, reads, snapshots, terms);
        assertTrue(reads > 1000 && snapshots > 100 && terms > 800, "the faults should actually bite");
    }

    private static void chaos(SimCluster c) throws Exception {
        Random r = c.rnd;
        int size = c.nodes.size();
        c.dropRate = r.nextInt(4) * 0.07;
        c.duplicateRate = r.nextInt(3) * 0.1;
        c.maxDelay = 1 + r.nextInt(6);
        c.compactEvery = r.nextBoolean() ? 15 : Integer.MAX_VALUE;
        for (int t = 0; t < 1200; t++) {
            c.step();
            int id = 1 + r.nextInt(size);
            if (r.nextInt(3) == 0) {
                // Anyone who thinks it leads gets work, including deposed leaders.
                for (int n = 1; n <= size; n++) {
                    c.propose(n, cmd(r.nextInt(1 << 20)));
                    c.read(n);
                }
            }
            if (r.nextInt(60) == 0) {
                if (c.nodes.get(id).core == null) {
                    c.restart(id);
                } else {
                    c.crash(id);
                }
            }
            if (r.nextInt(80) == 0) {
                c.group.replaceAll((k, v) -> 0);
                if (r.nextBoolean()) {
                    c.group.replaceAll((k, v) -> r.nextInt(2));
                }
            }
        }
    }

    // ------------------------------------------------------------- scenarios

    @Test
    void singleNodeClusterCommitsAndReadsAlone() throws Exception {
        SimCluster c = new SimCluster(1, 1);
        int leader = c.awaitLeader().id;
        SimCluster.Proposal p = c.propose(leader, cmd(1));
        c.read(leader);
        c.step();
        assertTrue(c.committed(p));
        assertEquals(1, c.readsServed);
    }

    @Test
    void minorityLeaderStepsDownAndItsWriteIsReplaced() throws Exception {
        SimCluster c = new SimCluster(3, 7);
        SimCluster.Node old = c.awaitLeader();
        c.run(20);
        c.isolate(old.id);
        SimCluster.Proposal lost = c.propose(old.id, cmd(1));
        c.read(old.id);
        c.run(100);
        assertNotEquals(RaftCore.Role.LEADER, old.core.role(), "no majority, so it must stop leading");
        assertFalse(c.committed(lost));
        assertEquals(0, c.readsServed, "it can't know it is still the leader");
        SimCluster.Proposal kept = c.propose(c.awaitLeader().id, cmd(2));
        c.assertRecovers();
        assertTrue(c.committed(kept));
        assertFalse(c.committed(lost));
    }

    @Test
    void noProgressWithoutAMajority() throws Exception {
        SimCluster c = new SimCluster(3, 3);
        int leader = c.awaitLeader().id;
        c.run(20);
        for (int id = 1; id <= 3; id++) {
            if (id != leader) {
                c.crash(id);
            }
        }
        SimCluster.Proposal p = c.propose(leader, cmd(1));
        c.run(300);
        assertFalse(c.committed(p));
        assertNull(c.leader());
        c.assertRecovers();
    }

    @Test
    void returningNodeDoesNotDisturbTheLeader() throws Exception {
        SimCluster c = new SimCluster(3, 5);
        SimCluster.Node leader = c.awaitLeader();
        c.run(20);
        long term = leader.core.term();
        int other = leader.id == 1 ? 2 : 1;
        c.isolate(other);
        c.run(300); // it keeps failing pre-votes, so its term stays put
        c.heal();
        c.run(50);
        assertEquals(term, leader.core.term());
        assertEquals(RaftCore.Role.LEADER, leader.core.role());
    }

    @Test
    void laggingNodeCatchesUpFromASnapshot() throws Exception {
        SimCluster c = new SimCluster(3, 9);
        c.compactEvery = 10;
        SimCluster.Node leader = c.awaitLeader();
        int other = leader.id == 1 ? 2 : 1;
        c.crash(other);
        for (int i = 0; i < 100; i++) {
            c.propose(leader.id, cmd(i));
            c.step();
        }
        c.assertRecovers();
        assertTrue(c.nodes.get(other).core.snapshotIndex() > 0);
    }

    // ------------------------------------------------------------- single node, scripted messages

    private static RaftCore core(MemoryStorage s) {
        return new RaftCore(RaftCore.Config.defaults(1, Set.of(1, 2, 3)), s, new Random(1));
    }

    private static VoteResponse vote(RaftCore c, VoteRequest q) throws Exception {
        c.receive(q);
        List<Message> out = c.drain().messages();
        return (VoteResponse) out.get(out.size() - 1);
    }

    @Test
    void votesOncePerTermEvenAcrossARestart() throws Exception {
        MemoryStorage s = new MemoryStorage();
        assertTrue(vote(core(s), new VoteRequest(2, 1, 5, false, 0, 0)).granted());
        s.crash();
        RaftCore c = core(s);
        assertFalse(vote(c, new VoteRequest(3, 1, 5, false, 9, 4)).granted(), "already voted for 2");
        assertTrue(vote(c, new VoteRequest(2, 1, 5, false, 0, 0)).granted(), "repeating a vote is fine");
        assertTrue(vote(c, new VoteRequest(3, 1, 6, false, 0, 0)).granted());
    }

    @Test
    void remembersAVoteGrantedInATermItAlreadyKnew() throws Exception {
        MemoryStorage s = new MemoryStorage();
        s.saveVote(5, RaftStorage.NO_VOTE);
        assertTrue(vote(core(s), new VoteRequest(2, 1, 5, false, 0, 0)).granted());
        s.crash();
        assertFalse(vote(core(s), new VoteRequest(3, 1, 5, false, 9, 4)).granted(), "already voted for 2");
    }

    @Test
    void refusesCandidatesWithAnOlderLog() throws Exception {
        MemoryStorage s = new MemoryStorage();
        s.saveVote(3, RaftStorage.NO_VOTE);
        s.append(new LogEntry(1, 1, cmd(1)));
        s.append(new LogEntry(2, 3, cmd(2)));
        s.sync();
        RaftCore c = core(s);
        assertFalse(vote(c, new VoteRequest(2, 1, 4, false, 9, 2)).granted(), "longer but older last term");
        assertFalse(vote(c, new VoteRequest(2, 1, 5, false, 1, 3)).granted(), "same last term but shorter");
        assertTrue(vote(c, new VoteRequest(2, 1, 6, false, 2, 3)).granted());
    }

    /** Figure 8 of the Raft paper: a majority holding an old entry does not make it committed. */
    @Test
    void oldTermEntriesCommitOnlyWithOneFromTheCurrentTerm() throws Exception {
        MemoryStorage s = new MemoryStorage();
        s.saveVote(2, RaftStorage.NO_VOTE);
        s.append(new LogEntry(1, 2, cmd(1)));
        s.sync();
        RaftCore c = core(s);
        while (c.role() == RaftCore.Role.FOLLOWER) {
            c.tick();
        }
        c.receive(new VoteResponse(2, 1, 2, true, true));
        c.receive(new VoteResponse(2, 1, 3, false, true));
        assertEquals(RaftCore.Role.LEADER, c.role());
        c.drain();
        c.receive(new AppendResponse(2, 1, 3, true, 1, 0));
        c.drain();
        assertEquals(0, c.commitIndex(), "entry 1 is on a majority, but from term 2");
        c.receive(new AppendResponse(2, 1, 3, true, 2, 0));
        c.drain();
        assertEquals(2, c.commitIndex());
    }

    @Test
    void delayedAppendDoesNotTruncateNewerEntries() throws Exception {
        RaftCore c = core(new MemoryStorage());
        List<LogEntry> three = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            three.add(new LogEntry(i, 1, cmd(i)));
        }
        c.receive(new AppendRequest(2, 1, 1, 0, 0, three, 0, 1));
        c.receive(new AppendRequest(2, 1, 1, 0, 0, three.subList(0, 1), 0, 1));
        assertEquals(3, c.lastIndex());
        c.receive(new AppendRequest(3, 1, 2, 1, 1, List.of(new LogEntry(2, 2, cmd(9))), 0, 1));
        assertEquals(2, c.lastIndex(), "a real conflict does replace the tail");
    }
}
