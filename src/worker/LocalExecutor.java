package worker;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Local parallel hashing engine for ONE assigned chunk.
 *
 * A fixed thread pool sized to the machine's physical core count
 * (Runtime.getRuntime().availableProcessors()). An assigned chunk
 * [start, end) is split into N contiguous sub-ranges, one HashTask per
 * sub-range, sharing one CancellationManager for the whole chunk:
 *
 *  - first match anywhere claims the shared result,
 *  - cancellation flag (external cancel/found) is observed by every task
 *    at its checkpoint,
 *  - on stop the pool is shut down (shutdown() -> grace -> shutdownNow()).
 *
 * This class never touches the network — it only exposes execute() to the
 * WorkerMain orchestration.
 */
public final class LocalExecutor {

    private final ExecutorService pool;
    private final int threads;

    private volatile List<Future<?>> running;

    public LocalExecutor() {
        this.threads = Math.max(1, Runtime.getRuntime().availableProcessors());
        this.pool = Executors.newFixedThreadPool(threads, r -> {
            Thread t = new Thread(r, "hash");
            t.setDaemon(true);
            return t;
        });
    }

    public int threadCount() {
        return threads;
    }

    /**
     * Hash the given chunk with the local pool. Blocks until every sub-task
     * has either finished the range, found the match, or been cancelled.
     *
     * @return the shared cancellation state for the chunk (holds the result
     *         if any task won it, plus the total hashes counted for the chunk).
     */
    public CancellationManager execute(long start, long end,
                                       String charset, int length, byte[] target) {
        CancellationManager cancellation = new CancellationManager();
        int n = threads;
        long span = end - start;
        long base = span / n;
        long rem = span % n;

        var futures = new java.util.ArrayList<Future<?>>(n);
        for (int t = 0; t < n; t++) {
            long s = start + t * base + Math.min(t, rem);
            long e = s + base + (t < rem ? 1 : 0);
            if (e <= s) continue;
            futures.add(pool.submit(new HashTask(s, e, charset, length, target, cancellation)));
        }
        running = futures;
        for (Future<?> f : futures) {
            try {
                f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (java.util.concurrent.CancellationException ignored) {
                // Expected: ABORT cancelled this future. The cancellation flag
                // has already told sibling tasks to stop; just keep waiting.
            } catch (java.util.concurrent.ExecutionException e) {
                // A task failed unexpectedly — stop the pool, surface to caller.
                System.err.println("[local] task failed: " + e.getCause());
                cancel();
                break;
            }
        }
        running = null;
        return cancellation;
    }

    /** Stop all in-flight work for the current chunk. */
    public void cancel() {
        if (running != null) {
            for (Future<?> f : running) f.cancel(true);
        }
    }

    public void shutdown() {
        cancel();
        pool.shutdown();
        try {
            if (!pool.awaitTermination(2, TimeUnit.SECONDS)) pool.shutdownNow();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pool.shutdownNow();
        }
    }
}
