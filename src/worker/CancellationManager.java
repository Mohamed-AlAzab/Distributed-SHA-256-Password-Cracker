package worker;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What all tasks in one chunk share: whether they should stop, the match
 * (the first task to find it wins by CAS, and that cancels the rest), and
 * the running total of hashes.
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

    /** Claims the found candidate; true only for the first caller. */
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
