package kvwal.raft;

import java.util.Objects;

/**
 * One slot of the replicated log. The command is opaque to Raft; an empty one is the no-op a new
 * leader appends. The array is shared rather than copied, so it must not be modified.
 */
public record LogEntry(long index, long term, byte[] command) {
    public LogEntry {
        Objects.requireNonNull(command, "command");
    }

    public boolean isNoOp() {
        return command.length == 0;
    }

    @Override
    public String toString() {
        return index + "@" + term + "(" + command.length + "B)";
    }
}
