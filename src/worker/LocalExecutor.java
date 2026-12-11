package worker;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Hashes one chunk using a thread pool with one thread per core. The chunk
 * is split into contiguous sub-ranges, one task each. Whoever finds a match
 * wins the shared result; cancelling stops everyone at their next checkpoint.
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
     * Hashes the chunk and blocks until it is done, found, or cancelled.
     * @return the shared state (result, if found, and hashes counted).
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
                // ABORT cancelled it; the others have been told to stop too.
            } catch (java.util.concurrent.ExecutionException e) {
                System.err.println("[local] task failed: " + e.getCause());
                cancel();
                break;
            }
        }
        running = null;
        return cancellation;
    }

    /** Stops whatever chunk is running. */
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
