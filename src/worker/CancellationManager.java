package worker;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared across all tasks of one chunk: stop-flag, the match
 * (first task to find it wins and cancels the rest), and hash totals.
 */
public final class CancellationManager {

    private final AtomicBoolean cancelled = new AtomicBoolean(false);
    private final AtomicReference<String> result = new AtomicReference<>(null);
    /** Candidate hashes across all tasks, so far. */
    private final AtomicLong totalHashes = new AtomicLong(0);

    public void cancel() {
        cancelled.set(true);
    }

    public boolean isCancelled() {
        return cancelled.get();
    }

    /** Claim the found candidate; true only for the first caller. */
    public boolean tryClaim(String candidate) {
        if (result.compareAndSet(null, candidate)) {
            cancel();
            return true;
        }
        return false;
    }

    public String result() {
        return result.get();
    }

    public long recordHashes(long count) {
        return totalHashes.addAndGet(count);
    }

    public long totalHashes() {
        return totalHashes.get();
    }
}
