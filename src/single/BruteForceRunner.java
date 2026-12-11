package single;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

import common.Constants;
import common.Keyspace;

/**
 * A single-process brute-force cracker. Reuses the exact same hashing
 * building blocks as the distributed Worker (Keyspace index<->candidate
 * conversion, odometer increment, SHA-256 via MessageDigest.isEqual),
 * so the single-process result is directly comparable to the cluster.
 *
 * Modes:
 *   search  - brute-force [0, N^L) until the target is found or exhausted.
 *   bench   - a fixed 5,000,000-hash workload across K threads, no early stop.
 */
public final class BruteForceRunner {

    /** The fixed benchmark workload. */
    public static final long BENCHMARK_HASHES = 5_000_000;
    /** Repetitions of each benchmark run, used for the averages. */
    public static final int BENCHMARK_REPETITIONS = 3;

    private final String charset;
    private final int length;

    public BruteForceRunner(String charset, int length) {
        this.charset = charset;
        this.length = length;
    }

    /**
     * Searches the whole keyspace [0, N^L) one index at a time, in order.
     * @return the matching candidate, or null if none matched.
     */
    public String search() {
        long total = Keyspace.totalSpace(charset, length);
        MessageDigest digest = newDigest();

        String candidate = Keyspace.indexToString(0, charset, length);
        for (long i = 0; i < total; i++) {
            byte[] actual = digest.digest(candidate.getBytes(StandardCharsets.UTF_8));
            if (MessageDigest.isEqual(actual, Constants.TARGET_BYTES)) {
                return candidate;
            }
            if (i + 1 < total) {
                String next = Keyspace.odometerIncrement(candidate, charset);
                if (next == null) break; // last index
                candidate = next;
            }
        }
        return null;
    }

    /**
     * The benchmark core: hash exactly [0, BENCHMARK_HASHES) candidates and
     * never stop early, even if the target appears in there. The candidate
     * stream is identical to search() — same first candidate, same odometer
     * increments — so both modes exercise the same logic.
     *
     * @param threads the number of hash threads (1 = single thread)
     * @return the wall-clock duration of the whole run, in nanoseconds
     */
    public long benchmark(int threads) {
        long n = BENCHMARK_HASHES;
        int nThreads = Math.max(1, threads);

        ExecutorService pool = nThreads > 1
                ? Executors.newFixedThreadPool(nThreads, r -> {
                    Thread t = new Thread(r, "bench-hash");
                    t.setDaemon(true);
                    return t;
                })
                : null; // one thread: run on the caller
        List<Future<?>> futures = new ArrayList<>(nThreads);

        long base = n / nThreads;
        long rem = n % nThreads;

        long startNs = System.nanoTime();
        for (int t = 0; t < nThreads; t++) {
            long s = t * base + Math.min(t, rem);
            long e = s + base + (t < rem ? 1 : 0);
            if (e <= s) continue;
            if (pool == null) {
                new Slice(s, e).run();
            } else {
                futures.add(pool.submit(new Slice(s, e)));
            }
        }
        for (Future<?> f : futures) {
            try {
                f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (pool != null) pool.shutdownNow();
                throw new RuntimeException("benchmark interrupted", e);
            } catch (java.util.concurrent.ExecutionException e) {
                if (pool != null) pool.shutdownNow();
                throw new RuntimeException("benchmark task failed", e.getCause());
            }
        }
        if (pool != null) pool.shutdownNow();
        return System.nanoTime() - startNs;
    }

    /** Hashes one contiguous slice [start, end). One MessageDigest per task. */
    private final class Slice implements Runnable {
        private final long start, end;

        Slice(long start, long end) {
            this.start = start;
            this.end = end;
        }

        @Override
        public void run() {
            // Same per-task digest rule as worker.HashTask: MessageDigest is
            // not thread-safe, so every task keeps its own instance.
            MessageDigest digest = newDigest();
            String candidate = Keyspace.indexToString(start, charset, length);
            for (long i = start; i < end; i++) {
                // Hash every candidate and ignore any match: the benchmark
                // must finish the full fixed workload.
                digest.digest(candidate.getBytes(StandardCharsets.UTF_8));
                if (i + 1 < end) {
                    candidate = Keyspace.odometerIncrement(candidate, charset);
                }
            }
        }
    }

    private static MessageDigest newDigest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 unavailable", e);
        }
    }

    /** Prints the full comparison table. */
    public void printReport(int cores) {
        long n = BENCHMARK_HASHES;
        System.out.println();
        System.out.println("=== Single-process SHA-256 benchmark ===");
        System.out.println("CPU cores available : " + cores);
        System.out.println("Workload            : " + n + " hashes (identical in both modes, no early stop)");
        System.out.println("Repetitions         : " + BENCHMARK_REPETITIONS);
        System.out.println();
        System.out.printf("%-18s | %22s | %22s%n", "Measurement",
                "Single thread", "Multi thread (" + cores + " cores)");
        System.out.printf("%-18s-+-%22s-+-%22s%n",
                "------------------", "--------------------", "--------------------");
        System.out.printf("%-18s | %22s | %22s%n", "Total hashes", n, n);

        System.out.println();
        System.out.println("[single thread] running " + BENCHMARK_REPETITIONS + " x " + n + " hashes");
        long singleNs = measure(BENCHMARK_REPETITIONS, () -> benchmark(1));
        System.out.println("[multi thread] running " + BENCHMARK_REPETITIONS + " x " + n + " hashes on "
                + cores + " cores");
        long multiNs = measure(BENCHMARK_REPETITIONS, () -> benchmark(cores));

        double singleS = singleNs / 1e9;
        double multiS = multiNs / 1e9;

        System.out.println();
        System.out.printf("%-18s | %21.3f s | %21.3f s%n", "Average time", singleS, multiS);
        System.out.printf("%-18s | %19.0f/s | %19.0f/s%n", "Hashes/second",
                n / singleS, n / multiS);
        System.out.printf("%-18s | %21s | %21.2fx%n", "Speedup", "1.00x", singleS / multiS);
        System.out.println();
    }

    /** Runs the workload R times, returns the average duration in ns. */
    private static long measure(int repetitions, Supplier<Long> run) {
        long sum = 0;
        for (int r = 0; r < repetitions; r++) {
            long ns = run.get();
            sum += ns;
            System.out.printf("  [rep %d/%d] %d ms%n", r + 1, repetitions,
                    ns / 1_000_000);
        }
        return sum / repetitions;
    }
}
