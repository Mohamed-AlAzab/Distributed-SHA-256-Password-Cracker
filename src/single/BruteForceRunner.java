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
 * Single-process brute-force cracker, using the same hashing building
 * blocks as the worker, so it's directly comparable to the cluster.
 *
 *   search  - brute-force the keyspace until found or exhausted.
 *   bench   - a fixed 5,000,000-hash workload, no early stop.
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

    /** Brute-force the whole keyspace in order. */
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
     * Hash exactly [0, BENCHMARK_HASHES) candidates with the given number
     * of threads, never stopping early.
     *
     * @return the wall-clock duration of the whole run, in nanoseconds
     */
    public long benchmark(int threads) {
        int nThreads = Math.max(1, threads);
        ExecutorService pool = Executors.newFixedThreadPool(nThreads, r -> {
            Thread t = new Thread(r, "bench-hash");
            t.setDaemon(true);
            return t;
        });
        return runSlices(nThreads, pool, BENCHMARK_HASHES); // pool shut down inside
    }

    /** Split [0, n) into equal slices, run them, wait, return elapsed ns. */
    private long runSlices(int nThreads, ExecutorService pool, long n) {
        List<Future<?>> futures = new ArrayList<>(nThreads);
        long base = n / nThreads, rem = n % nThreads;

        long startNs = System.nanoTime();
        for (int t = 0; t < nThreads; t++) {
            long s = t * base + Math.min(t, rem);
            long e = s + base + (t < rem ? 1 : 0);
            if (e <= s) continue;
            futures.add(pool.submit(new Slice(s, e)));
        }
        try {
            for (Future<?> f : futures) {
                try {
                    f.get();
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new RuntimeException("benchmark task failed", e.getCause());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("benchmark interrupted", e);
        } finally {
            pool.shutdownNow();
        }
        return System.nanoTime() - startNs;
    }

    /** Hash one slice [start, end). One MessageDigest per task. */
    private final class Slice implements Runnable {
        private final long start, end;

        Slice(long start, long end) {
            this.start = start;
            this.end = end;
        }

        @Override
        public void run() {
            // One digest per task: MessageDigest is not thread-safe.
            MessageDigest digest = newDigest();
            String candidate = Keyspace.indexToString(start, charset, length);
            for (long i = start; i < end; i++) {
                // Hash everything and ignore matches: full workload, no early stop.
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

    /** Run both modes and print the comparison table. */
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

    /** Run the workload R times; return the average duration in ns. */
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
