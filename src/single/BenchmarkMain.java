package single;

import common.Constants;

/**
 * Entry point for the single-process cracker and the speedup benchmark.
 *
 *   java single.BenchmarkMain bench   (default — runs the benchmark table)
 *   java single.BenchmarkMain search  (brute-forces the keyspace of the
 *                                      Constants target; prints the password
 *                                      or "NOT FOUND")
 */
public final class BenchmarkMain {

    public static void main(String[] args) {
        String mode = args.length > 0 ? args[0] : "bench";

        // Same configuration validation as the Coordinator: a bad
        // target/charset/length is a clean error + exit code 2.
        try {
            String problem = Constants.validateSearchConfig();
            if (problem != null) {
                fail(problem);
            }
        } catch (ExceptionInInitializerError
                 | IllegalStateException
                 | ArithmeticException
                 | IllegalArgumentException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            String problem = (cause instanceof ArithmeticException)
                    ? "the keyspace (N^L) does not fit in a 64-bit counter — "
                      + "reduce the charset size or the password length"
                    : (cause.getMessage() == null ? cause.toString() : cause.getMessage());
            fail(problem);
        }

        System.out.println("=== Distributed SHA-256 Cracker — SINGLE PROCESS ===");
        System.out.println("[config] target=" + Constants.TARGET_HEX);
        System.out.println("[config] charset=" + Constants.CHARSET
                + " length=" + Constants.PASSWORD_LENGTH
                + " keyspace=" + Constants.TOTAL_SPACE);
        System.out.println("[config] mode=" + mode
                + " cores=" + Runtime.getRuntime().availableProcessors());

        BruteForceRunner runner = new BruteForceRunner(
                Constants.CHARSET, Constants.PASSWORD_LENGTH);

        if ("search".equals(mode)) {
            long t0 = System.currentTimeMillis();
            String found = runner.search();
            long ms = System.currentTimeMillis() - t0;
            if (found != null) {
                System.out.printf("=== PASSWORD FOUND: %s (after %d ms) ===%n", found, ms);
            } else {
                System.out.printf("=== NOT FOUND (keyspace exhausted after %d ms) ===%n", ms);
            }
        } else if ("bench".equals(mode)) {
            runner.printReport(Runtime.getRuntime().availableProcessors());
        } else {
            System.err.println("Unknown mode: " + mode + " (use 'bench' or 'search')");
            System.exit(2);
        }
    }

    private static void fail(String problem) {
        System.err.println("Configuration error: " + problem);
        System.err.println("Fix the value in src/common/Constants.java and restart.");
        System.exit(2);
    }
}
