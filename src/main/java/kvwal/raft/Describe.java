package kvwal.raft;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/** Turns stored data into text for people. Never throws, whatever the bytes are. */
final class Describe {
    /** For the console, where a line should stay a line. */
    static final int SHORT = 80;
    /** For the readable files. */
    static final int LONG = 2_000;

    private Describe() {
    }

    static String entry(LogEntry e, int maxValue) {
        if (e.isNoOp()) {
            return "(empty entry: marks the start of term " + e.term() + ")";
        }
        try {
            return command(KvCommand.decode(e.command()), maxValue);
        } catch (RuntimeException ex) {
            return "(" + e.command().length + " bytes)";
        }
    }

    static String command(KvCommand c, int maxValue) {
        return c.value() == null ? "DELETE " + text(c.key(), maxValue)
                : "PUT " + text(c.key(), maxValue) + " = " + value(c.value(), maxValue);
    }

    /** UTF-8 text in quotes, anything else in hex. */
    static String value(byte[] b, int max) {
        try {
            return text(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(b)).toString(), max);
        } catch (CharacterCodingException e) {
            int shown = Math.min(b.length, max / 2);
            return "0x" + HexFormat.of().formatHex(b, 0, shown)
                    + (shown < b.length ? "... (" + b.length + " bytes)" : "");
        }
    }

    /** Escapes everything that could break the line or, worse, be a command to the terminal. */
    static String text(String s, int max) {
        StringBuilder out = new StringBuilder("\"");
        int shown = Math.min(s.length(), max);
        for (int i = 0; i < shown; i++) {
            char c = s.charAt(i);
            int type = Character.getType(c);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (type == Character.CONTROL || type == Character.FORMAT
                            || type == Character.LINE_SEPARATOR || type == Character.PARAGRAPH_SEPARATOR) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
        if (shown < s.length()) {
            out.append("... (").append(s.length()).append(" characters)");
        }
        return out.toString();
    }

    static String range(long from, long to) {
        return from == to ? "entry " + from : "entries " + from + "-" + to;
    }
}
