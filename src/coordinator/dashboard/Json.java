package coordinator.dashboard;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Minimal JSON writer for the dashboard snapshot.
 *
 * JDK-only (no external JSON library). Supports object, array, string,
 * number, boolean and null. Strings are fully escaped (quotes, backslash
 * and control characters), so an untrusted worker hostname can never break
 * out of a JSON string value.
 *
 * <p>Usage sketch:
 * <pre>
 * Json j = Json.begin();
 * j.beginObject()
 *  .str("state", "RUNNING")
 *  .member("workers").beginArray();
 * for (Worker w : ...) { j.beginObject().str("id",w.id).num("cores",w.cores).end(); }
 * j.end(); // ends array
 * j.end(); // ends root object
 * out.println(j);
 * </pre>
 */
public final class Json {

    private final StringBuilder sb = new StringBuilder(1024);
    /** Open containers in order, innermost last. */
    private final Deque<Boolean> arrays = new ArrayDeque<>();
    /** For each open container: does the next value need a leading comma? */
    private final Deque<Boolean> comma = new ArrayDeque<>();
    /** Set by {@link #member(String)}; consumed by the next value writer. */
    private String pendingKey = null;

    private Json() {}

    /** Create a fresh writer with nothing started. */
    public static Json begin() {
        return new Json();
    }

    // ---- containers ------------------------------------------------------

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

    /** End the innermost open container (object or array). */
    public Json end() {
        if (arrays.isEmpty()) throw new IllegalStateException("end() with no open container");
        if (arrays.pop()) sb.append(']');
        else sb.append('}');
        comma.pop();
        markValue(); // the container itself was a value in the outer container
        return this;
    }

    /** Declare the key of the next member (must be inside an object). */
    public Json member(String key) {
        if (arrays.isEmpty() || arrays.peek()) {
            throw new IllegalStateException("member() outside an object: " + key);
        }
        pendingKey = key;
        return this;
    }

    // ---- scalar values --------------------------------------------------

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

    /** Append a raw JSON fragment as the next value/key (used to splice sub-builders). */
    public Json raw(String json) {
        comma();
        String key = consumeKey();
        if (key != null) sb.append('"').append(escape(key)).append("\":");
        sb.append(json);
        markValue();
        return this;
    }

    // ---- array elements ---------------------------------------------------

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

    // ---- internals ------------------------------------------------------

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
        // The innermost open container needs a comma before the next value.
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
