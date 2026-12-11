package worker;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import common.Keyspace;

/**
 * Hashes one slice of the keyspace. Each task keeps its own MessageDigest
 * (it is not thread-safe), walks the candidates by odometer increment, and
 * checks for cancellation every CHECKPOINT hashes so an ABORT lands quickly
 * even on a fully busy core.
 */
public final class HashTask implements Runnable {

    private static final int CHECKPOINT = 5_000;

    private final long start;   // inclusive
    private final long end;     // exclusive
    private final String charset;
    private final int length;
    private final byte[] target;         // the 32-byte digest to find
    private final CancellationManager cancellation;

    public HashTask(long start, long end, String charset, int length,
                    byte[] target, CancellationManager cancellation) {
        this.start = start;
        this.end = end;
        this.charset = charset;
        this.length = length;
        this.target = target;
        this.cancellation = cancellation;
    }

    @Override
    public void run() {
        final MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 unavailable", e);
        }

        if (end <= start) return;

        String candidate = Keyspace.indexToString(start, charset, length);
        for (long i = start; i < end; i++) {
            byte[] actual = digest.digest(candidate.getBytes(StandardCharsets.UTF_8));
            if (MessageDigest.isEqual(actual, target)) {
                if (cancellation.tryClaim(candidate)) {
                    cancellation.recordHashes(i - start + 1);
                    return; // found it
                }
            }

            long done = i - start + 1;
            if (done % CHECKPOINT == 0
                    && (cancellation.isCancelled() || Thread.currentThread().isInterrupted())) {
                cancellation.recordHashes(done);
                return;
            }

            if (i + 1 < end) {
                candidate = Keyspace.odometerIncrement(candidate, charset);
                if (candidate == null) { // should not happen inside the range
                    cancellation.recordHashes(done);
                    return;
                }
            }
        }
        cancellation.recordHashes(end - start);
    }
}
