package worker;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class AllInOneRunner {

    static class Keyspace {
        private final String charset;
        private final int length;
        private final long totalSpace;

        public Keyspace(String charset, int length) {
            if (charset == null || charset.isEmpty()) {
                throw new IllegalArgumentException("Charset must not be empty");
            }
            if (length <= 0) {
                throw new IllegalArgumentException("Length must be positive");
            }

            Set<Character> seen = new HashSet<>();
            for (int i = 0; i < charset.length(); i++) {
                char c = charset.charAt(i);
                if (!seen.add(c)) {
                    throw new IllegalArgumentException("Charset must not contain duplicate characters");
                }
            }

            this.charset = charset;
            this.length = length;
            this.totalSpace = computeTotalSpace(charset.length(), length);
        }

        public static long computeTotalSpace(int base, int length) {
            long result = 1L;
            for (int i = 0; i < length; i++) {
                result = Math.multiplyExact(result, base);
            }
            return result;
        }

        public String getCharset() {
            return charset;
        }

        public int getLength() {
            return length;
        }

        public long getTotalSpace() {
            return totalSpace;
        }

        public String indexToPassword(long index) {
            if (index < 0 || index >= totalSpace) {
                throw new IndexOutOfBoundsException("Index out of range: " + index);
            }
            int base = charset.length();
            char[] chars = new char[length];
            long current = index;
            for (int pos = length - 1; pos >= 0; pos--) {
                int rem = (int) (current % base);
                chars[pos] = charset.charAt(rem);
                current /= base;
            }
            return new String(chars);
        }

        public long passwordToIndex(String password) {
            if (password == null || password.length() != length) {
                throw new IllegalArgumentException("Invalid password length");
            }
            int base = charset.length();
            long index = 0L;
            for (int i = 0; i < length; i++) {
                int digit = charset.indexOf(password.charAt(i));
                if (digit < 0) {
                    throw new IllegalArgumentException("Character not in charset");
                }
                index = Math.multiplyExact(index, base);
                index = Math.addExact(index, digit);
            }
            return index;
        }

        public char[] nextCandidate(char[] current) {
            int base = charset.length();
            char firstChar = charset.charAt(0);
            for (int i = length - 1; i >= 0; i--) {
                int idx = charset.indexOf(current[i]);
                if (idx + 1 < base) {
                    current[i] = charset.charAt(idx + 1);
                    return current;
                }
                current[i] = firstChar;
            }
            return current;
        }
    }

    static final class HashUtils {
        private HashUtils() {
        }

        public static MessageDigest newSha256Digest() {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 not available", e);
            }
        }

        public static byte[] sha256Bytes(MessageDigest digest, String text) {
            digest.reset();
            return digest.digest(text.getBytes(StandardCharsets.UTF_8));
        }

        public static String sha256Hex(String text) {
            byte[] hash = sha256Bytes(newSha256Digest(), text);
            return HexFormat.of().formatHex(hash).toLowerCase();
        }

        public static byte[] hexToBytes(String hex) {
            if (hex == null || hex.length() != 64) {
                throw new IllegalArgumentException("Target SHA-256 hex must be 64 characters");
            }
            return HexFormat.of().parseHex(hex.toLowerCase());
        }
    }

    static class CancellationManager {
        private final AtomicBoolean cancelled = new AtomicBoolean(false);
        private final AtomicReference<String> foundPassword = new AtomicReference<>(null);

        public boolean isCancelled() {
            return cancelled.get();
        }

        public void cancel() {
            cancelled.set(true);
        }

        public void reportFound(String candidate) {
            if (foundPassword.compareAndSet(null, candidate)) {
                cancelled.set(true);
            }
        }

        public String getFoundPassword() {
            return foundPassword.get();
        }
    }

    static class HashTask implements Callable<String> {
        private final Keyspace keyspace;
        private final byte[] targetDigest;
        private final long startIndex;
        private final long endIndex;
        private final CancellationManager cancellation;
        private final int checkInterval = 2000;

        public HashTask(Keyspace keyspace,
                        byte[] targetDigest,
                        long startIndex,
                        long endIndex,
                        CancellationManager cancellation) {
            this.keyspace = keyspace;
            this.targetDigest = targetDigest;
            this.startIndex = startIndex;
            this.endIndex = endIndex;
            this.cancellation = cancellation;
        }

        @Override
        public String call() {
            if (startIndex >= endIndex || cancellation.isCancelled()) {
                return null;
            }

            MessageDigest digest = HashUtils.newSha256Digest();
            char[] currentChars = keyspace.indexToPassword(startIndex).toCharArray();
            long count = endIndex - startIndex;
            int steps = 0;

            for (long i = 0; i < count; i++) {
                if (steps++ >= checkInterval) {
                    steps = 0;
                    if (cancellation.isCancelled() || Thread.currentThread().isInterrupted()) {
                        return null;
                    }
                }

                String candidate = new String(currentChars);
                byte[] actual = HashUtils.sha256Bytes(digest, candidate);
                if (MessageDigest.isEqual(actual, targetDigest)) {
                    cancellation.reportFound(candidate);
                    return candidate;
                }

                if (i + 1 < count) {
                    keyspace.nextCandidate(currentChars);
                }
            }
            return null;
        }
    }

    static class LocalExecutor {
        private final int threadsCount;

        public LocalExecutor(int threadsCount) {
            if (threadsCount <= 0) {
                throw new IllegalArgumentException("Threads count must be positive");
            }
            this.threadsCount = threadsCount;
        }

        public String searchRange(Keyspace keyspace,
                                  String targetHex,
                                  long startInclusive,
                                  long endExclusive,
                                  CancellationManager cancellation) {
            byte[] targetBytes = HashUtils.hexToBytes(targetHex);
            long total = endExclusive - startInclusive;
            if (total <= 0) {
                return null;
            }

            int actualThreads = (int) Math.min(threadsCount, total);
            ExecutorService pool = Executors.newFixedThreadPool(actualThreads);
            List<Future<String>> futures = new ArrayList<>(actualThreads);

            long baseChunk = total / actualThreads;
            long remainder = total % actualThreads;
            long currentStart = startInclusive;

            for (int t = 0; t < actualThreads; t++) {
                long extra = (t < remainder) ? 1L : 0L;
                long currentEnd = currentStart + baseChunk + extra;
                HashTask task = new HashTask(keyspace, targetBytes, currentStart, currentEnd, cancellation);
                futures.add(pool.submit(task));
                currentStart = currentEnd;
            }

            String found = null;
            try {
                for (Future<String> f : futures) {
                    if (cancellation.getFoundPassword() != null) {
                        found = cancellation.getFoundPassword();
                        break;
                    }
                    try {
                        String res = f.get();
                        if (res != null) {
                            found = res;
                            break;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (ExecutionException ignored) {
                    }
                }
            } finally {
                for (Future<String> f : futures) {
                    f.cancel(true);
                }
                pool.shutdownNow();
            }

            return found != null ? found : cancellation.getFoundPassword();
        }
    }

    public static void main(String[] args) {
        Keyspace keyspace = new Keyspace("abcdefghijklmnopqrstuvwxyz0123456789", 5);
        String targetPassword = "z9x2a";
        String targetHash = HashUtils.sha256Hex(targetPassword);
        long total = keyspace.getTotalSpace();

        CancellationManager singleCancel = new CancellationManager();
        LocalExecutor singleExec = new LocalExecutor(1);
        long t1Start = System.nanoTime();
        String res1 = singleExec.searchRange(keyspace, targetHash, 0, total, singleCancel);
        long t1End = System.nanoTime();

        CancellationManager multiCancel = new CancellationManager();
        int cores = Runtime.getRuntime().availableProcessors();
        LocalExecutor multiExec = new LocalExecutor(cores);
        long t2Start = System.nanoTime();
        String res2 = multiExec.searchRange(keyspace, targetHash, 0, total, multiCancel);
        long t2End = System.nanoTime();

        System.out.println("Found (Single): " + res1 + " in " + ((t1End - t1Start) / 1_000_000.0) + " ms");
        System.out.println("Found (Multi " + cores + " cores): " + res2 + " in " + ((t2End - t2Start) / 1_000_000.0) + " ms");
    }
}
