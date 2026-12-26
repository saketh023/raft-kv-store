package kvwal.raft;

/** State machine contents after applying every entry up to {@code index}, whose term was {@code term}. */
public record RaftSnapshot(long index, long term, byte[] data) {
    /** The state before the first entry. */
    public static final RaftSnapshot EMPTY = new RaftSnapshot(0, 0, new byte[0]);

    @Override
    public String toString() {
        return "snapshot " + index + "@" + term + "(" + data.length + "B)";
    }
}
