package common;

/**
 * All the settings in one place. Change a value here and recompile.
 */
public final class Constants {

    private Constants() {}

    // Crack target: the SHA-256 digest to find, as 64 hex characters.

    // 99999 - 5
    // public static final String TARGET_HEX = "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145";

    // testt - 5
    // public static final String TARGET_HEX = "822e54d37dd37d83776ed8aac05e4578e8b201d8f3fa366bdc60b75228bc835f";

    // mero12 - 6
    public static final String TARGET_HEX = "9e499c7946345c8c6f9db8163af3b6a6278a7f080826a7003c65eb4c7ca4968b";

    public static final int PASSWORD_LENGTH = 6;
    public static final byte[] TARGET_BYTES = Keyspace.hexToBytes(TARGET_HEX);

    // The search space: all PASSWORD_LENGTH combinations of CHARSET.
    public static final String CHARSET = "abcdefghijklmnopqrstuvwxyz0123456789";

    /** CHARSET.length() ^ PASSWORD_LENGTH. */
    public static final long TOTAL_SPACE = Keyspace.totalSpace(CHARSET, PASSWORD_LENGTH);

    public static final int WORKER_PORT = 9000;     // workers connect here
    public static final int DASHBOARD_PORT = 9001;  // read-only web dashboard

    // A chunk is roughly CHUNK_WINDOW_SEC seconds of hashing at the worker's
    // measured rate, clamped to [CHUNK_SIZE_MIN, CHUNK_SIZE_MAX].
    public static final int CHUNK_WINDOW_SEC = 10;
    public static final long CHUNK_SIZE_MIN = 1_000;
    public static final long CHUNK_SIZE_MAX = 5_000_000L;

    // Phones pause (screen off, backgrounded, thermal throttle), so a chunk that
    // overruns its lease wastes its range on re-hash. Give mobile workers a
    // shorter, smaller chunk: ~CHUNK_WINDOW_SEC_MOBILE of work, capped lower.
    public static final int CHUNK_WINDOW_SEC_MOBILE = 5;
    public static final long CHUNK_SIZE_MAX_MOBILE = 1_000_000L;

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
     * Check the settings a human can break (target, charset, length).
     * @return null if fine, otherwise what's wrong with them.
     */
    public static String validateSearchConfig() {
        try {
            // Parsed already at class init; this catches anything odd a second time.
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
        // Sanity-check the numbers we can't fix from the command line.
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
