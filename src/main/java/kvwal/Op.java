package kvwal;

/** The two mutations a log record can carry. */
public enum Op {
    PUT((byte) 1),
    DELETE((byte) 2);

    final byte code;

    Op(byte code) {
        this.code = code;
    }

    static Op fromCode(byte code) {
        for (Op op : values()) {
            if (op.code == code) {
                return op;
            }
        }
        return null;
    }
}
