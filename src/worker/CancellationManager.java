package worker;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared cancellation/result state for every HashTask in a Worker run.
 * Each HashTask polls cancelled() at its cancellation checkpoint and, when it
 * finds a match, races result.compareAndSet(null, candidate) — only the first
 * winner succeeds. The first winner sets cancelled() so sibling tasks exit.
 */
public final class CancellationManager {

    private final AtomicBoolean cancelled = new AtomicBoolean(false);
    private final AtomicReference<String> result = new AtomicReference<>(null);
    /** Total candidates hashed across all tasks (for progress + rate metrics). */
    private final AtomicLong totalHashes = new AtomicLong(0);

    public void cancel() {
        cancelled.set(true);
    }

    public boolean isCancelled() {
        return cancelled.get();
    }

    /**
     * Try to claim the found candidate. Returns true only for the first caller.
     */
    public boolean tryClaim(String candidate) {
        if (result.compareAndSet(null, candidate)) {
            cancel(); // siblings stop at their next checkpoint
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
