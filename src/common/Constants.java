package common;

/**
 * The single place to change any setting — every constant used across the
 * whole project (target, char-set, ports, chunk and timing) lives here.
 * Edit a value, recompile, done.
 */
public final class Constants {

    private Constants() {}

    // Crack target: the SHA-256 digest to find, as 64 hex characters.
    public static final String TARGET_HEX =
            "dd77d2afa39ca78fa21f13d09673f1621bd5940ef8cef32166025dbe8457617b";
    public static final byte[] TARGET_BYTES = Keyspace.hexToBytes(TARGET_HEX);

    // The search space: all PASSWORD_LENGTH combinations of CHARSET.
    public static final String CHARSET = "abcdefghijklmnopqrstuvwxyz0123456789";
    public static final int PASSWORD_LENGTH = 5;
    /** CHARSET.length() ^ PASSWORD_LENGTH. */
    public static final long TOTAL_SPACE = Keyspace.totalSpace(CHARSET, PASSWORD_LENGTH);

    public static final int WORKER_PORT = 9000;     // workers connect here
    public static final int DASHBOARD_PORT = 9001;  // read-only web dashboard

    // A chunk is roughly CHUNK_WINDOW_SEC seconds of hashing at the worker's
    // measured rate, clamped to [CHUNK_SIZE_MIN, CHUNK_SIZE_MAX].
    public static final int CHUNK_WINDOW_SEC = 10;
    public static final long CHUNK_SIZE_MIN = 1_000;
    public static final long CHUNK_SIZE_MAX = 50_000_000L;

    // Timing. Keep HEARTBEAT_GRACE_MS comfortably above one
    // WORKER_HEARTBEAT_MS so a slow tick is not mistaken for a dead worker.
    public static final long LEASE_TIMEOUT_MS = 30_000L;         // max quiet time on a chunk
    public static final long WORKER_HEARTBEAT_MS = 1_000L;       // worker -> coordinator tick
    public static final long HEARTBEAT_GRACE_MS = 10_000L;       // worker declared dead
    public static final long MONITOR_TICK_MS = 1_000L;           // coordinator monitor tick

    // Gap between the ABORT broadcast and the terminal FINISHED, so every
    // worker sees the ABORT before the end-of-run message.
    public static final long ABORT_TO_FINISHED_MS = 250L;

    /**
     * Checks the search configuration a human can change: the target digest,
     * the charset, the length, and whether N^L fits in a long. Called before
     * the Coordinator starts, so a bad configuration is reported as a clean
     * message and a non-zero exit code — never a stack trace.
     *
     * @return null if the configuration is usable, otherwise a
     *         user-friendly error description.
     */
    public static String validateSearchConfig() {
        try {
            // TARGET_HEX is parsed into TARGET_BYTES by the class initializer;
            // a malformed digest would have thrown ArithmeticException/
            // NumberFormatException/IllegalArgumentException during class init.
            Keyspace.hexToBytes(TARGET_HEX);
        } catch (IllegalArgumentException e) {
            return "invalid SEARCH_TARGET digest: " + e.getMessage();
        }
        if (CHARSET.isEmpty()) {
            return "CHARSET must not be empty";
        }
        boolean[] seen = new boolean[65536];
        for (int i = 0; i < CHARSET.length(); i++) {
            char c = CHARSET.charAt(i);
            if (seen[c]) return "CHARSET contains the duplicate character '" + c + "'";
            seen[c] = true;
        }
        if (PASSWORD_LENGTH <= 0) {
            return "PASSWORD_LENGTH must be positive, was " + PASSWORD_LENGTH;
        }
        try {
            Keyspace.totalSpace(CHARSET, PASSWORD_LENGTH);
        } catch (ArithmeticException e) {
            return "the keyspace (N^L = " + CHARSET.length() + "^" + PASSWORD_LENGTH
                    + ") does not fit in a 64-bit counter — reduce the charset size or the password length";
        }
        return null;
    }

    static {
        // Validate every timing/port/size value once, up front. (The search
        // configuration itself is checked by validateSearchConfig() before
        // the Coordinator starts, so a typo in the charset, length or
        // target is reported as a friendly error, not a crash.)
        if (WORKER_PORT < 1 || WORKER_PORT > 65535) throw new IllegalStateException("Invalid WORKER_PORT: " + WORKER_PORT);
        if (DASHBOARD_PORT < 1 || DASHBOARD_PORT > 65535) throw new IllegalStateException("Invalid DASHBOARD_PORT: " + DASHBOARD_PORT);
        if (CHUNK_WINDOW_SEC < 1) throw new IllegalStateException("CHUNK_WINDOW_SEC must be >= 1 second");
        if (LEASE_TIMEOUT_MS < 1_000) throw new IllegalStateException("LEASE_TIMEOUT_MS must be >= 1000 ms");
        if (WORKER_HEARTBEAT_MS < 100) throw new IllegalStateException("WORKER_HEARTBEAT_MS must be >= 100 ms");
        if (HEARTBEAT_GRACE_MS < WORKER_HEARTBEAT_MS * 5)
            throw new IllegalStateException("HEARTBEAT_GRACE_MS must be >= 5 heartbeat intervals");
        if (CHUNK_SIZE_MIN < 1 || CHUNK_SIZE_MAX < CHUNK_SIZE_MIN)
            throw new IllegalStateException("Invalid chunk size bounds");
        if (ABORT_TO_FINISHED_MS < 0) throw new IllegalStateException("ABORT_TO_FINISHED_MS must be >= 0");
    }
}
