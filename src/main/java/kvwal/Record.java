package kvwal;

import java.util.Arrays;
import java.util.Objects;

/**
 * One logical mutation. {@code value} is null for {@link Op#DELETE}.
 * {@code seq} is assigned by the store and strictly increases across the whole history,
 * including across snapshots, so recovery can tell which log records a snapshot already covers.
 */
public record Record(Op op, long seq, String key, byte[] value) {

    public Record {
        Objects.requireNonNull(op, "op");
        Objects.requireNonNull(key, "key");
        if (op == Op.PUT) {
            Objects.requireNonNull(value, "value");
        } else if (value != null) {
            throw new IllegalArgumentException("DELETE carries no value");
        }
    }

    public static Record put(long seq, String key, byte[] value) {
        return new Record(Op.PUT, seq, key, value);
    }

    public static Record delete(long seq, String key) {
        return new Record(Op.DELETE, seq, key, null);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Record r
                && op == r.op && seq == r.seq && key.equals(r.key) && Arrays.equals(value, r.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(op, seq, key) * 31 + Arrays.hashCode(value);
    }

    @Override
    public String toString() {
        return op + "#" + seq + "(" + key + (value == null ? "" : ", " + value.length + "B") + ")";
    }
}
