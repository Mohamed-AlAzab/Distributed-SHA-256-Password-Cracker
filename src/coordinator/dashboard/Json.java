package coordinator.dashboard;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * A small JSON writer for the dashboard snapshot — no JSON library.
 * Strings are fully escaped, so a worker hostname can never break out of
 * its JSON string.
 */
public final class Json {

    private final StringBuilder sb = new StringBuilder(1024);
    /** One entry per open container: true = array. */
    private final Deque<Boolean> arrays = new ArrayDeque<>();
    /** Whether the next value needs a leading comma. */
    private final Deque<Boolean> comma = new ArrayDeque<>();
    /** Key set by member(), written out with the next value. */
    private String pendingKey = null;

    private Json() {}

    /** Fresh writer. */
    public static Json begin() {
        return new Json();
    }

    public Json beginObject() {
        comma();
        String key = consumeKey();
        if (key != null) sb.append('"').append(escape(key)).append("\":");
        sb.append('{');
        arrays.push(false);
        comma.push(false);
        return this;
    }

    public Json beginArray() {
        comma();
        String key = consumeKey();
        if (key != null) sb.append('"').append(escape(key)).append("\":");
        sb.append('[');
        arrays.push(true);
        comma.push(false);
        return this;
    }

    /** Closes the innermost container. */
    public Json end() {
        if (arrays.isEmpty()) throw new IllegalStateException("end() with no open container");
        if (arrays.pop()) sb.append(']');
        else sb.append('}');
        comma.pop();
        markValue(); // the container itself was a value in the outer container
        return this;
    }

    /** Says the next value belongs under this key. */
    public Json member(String key) {
        if (arrays.isEmpty() || arrays.peek()) {
            throw new IllegalStateException("member() outside an object: " + key);
        }
        pendingKey = key;
        return this;
    }

    public Json str(String key, String value) {
        openMember(key);
        if (value == null) sb.append("null");
        else sb.append('"').append(escape(value)).append('"');
        markValue();
        return this;
    }

    public Json num(String key, long value) {
        openMember(key);
        sb.append(value);
        markValue();
        return this;
    }

    public Json num(String key, double value) {
        openMember(key);
        if (Double.isNaN(value) || Double.isInfinite(value)) value = 0.0;
        sb.append(value);
        markValue();
        return this;
    }

    public Json bool(String key, boolean value) {
        openMember(key);
        sb.append(value ? "true" : "false");
        markValue();
        return this;
    }

    /** Splices a JSON fragment built by another writer. */
    public Json raw(String json) {
        comma();
        String key = consumeKey();
        if (key != null) sb.append('"').append(escape(key)).append("\":");
        sb.append(json);
        markValue();
        return this;
    }

    public Json elStr(String value) {
        checkArray("elStr");
        comma();
        if (value == null) sb.append("null");
        else sb.append('"').append(escape(value)).append('"');
        markValue();
        return this;
    }

    public Json elNum(long value) {
        checkArray("elNum");
        comma();
        sb.append(value);
        markValue();
        return this;
    }

    public Json elBool(boolean value) {
        checkArray("elBool");
        comma();
        sb.append(value ? "true" : "false");
        markValue();
        return this;
    }

    @Override
    public String toString() {
        return sb.toString();
    }

    private void openMember(String key) {
        comma();
        if (arrays.peek()) throw new IllegalStateException("keyed value inside array: " + key);
        sb.append('"').append(escape(key)).append("\":");
    }

    private void checkArray(String what) {
        if (arrays.isEmpty() || !arrays.peek()) {
            throw new IllegalStateException(what + "() outside an array");
        }
    }

    private String consumeKey() {
        String k = pendingKey;
        pendingKey = null;
        return k;
    }

    private void comma() {
        if (!comma.isEmpty() && comma.peek()) sb.append(',');
    }

    private void markValue() {
        if (!comma.isEmpty()) {
            comma.pop();
            comma.push(true);
        }
    }

    private static String escape(String s) {
        StringBuilder out = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':  out.append("\\\""); break;
                case '\\': out.append("\\\\"); break;
                case '\n': out.append("\\n"); break;
                case '\r': out.append("\\r"); break;
                case '\t': out.append("\\t"); break;
                case '\b': out.append("\\b"); break;
                case '\f': out.append("\\f"); break;
                default:
                    if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
            }
        }
        return out.toString();
    }
}
