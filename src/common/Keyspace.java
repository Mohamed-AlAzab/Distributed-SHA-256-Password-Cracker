package common;

/**
 * Keyspace utilities: the search space is the integer interval [0, N^L) where
 * N is the charset size and L the password length. Candidates are mixed-radix
 * (base-N) representations of a index, with the first charset character = 0.
 *
 *   indexToString(0)                = "aaaaa"  (default charset, L=5)
 *   indexToString(N^L - 1)          = "99999"
 *   indexToString(index+1)          = odometerIncrement(indexToString(index))
 *
 * totalSpace() uses Math.multiplyExact() so a configuration whose space does
 * not fit in a long is rejected before any socket is opened.
 */
public final class Keyspace {

    private Keyspace() {}

    /**
     * @return N^L, or throws ArithmeticException if the product overflows long.
     * @throws IllegalArgumentException for null/empty charset or non-positive length.
     */
    public static long totalSpace(String charset, int length) {
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset must not be null or empty");
        }
        if (length <= 0) {
            throw new IllegalArgumentException("Password length must be positive, was " + length);
        }
        return powExact(charset.length(), length);
    }

    /** N^length computed with multiplyExact at every step. */
    private static long powExact(long base, int exp) {
        long result = 1;
        for (int i = 0; i < exp; i++) {
            result = Math.multiplyExact(result, base);
        }
        return result;
    }

    /** Converts a global index to its candidate string using the charset as digits. */
    public static String indexToString(long index, String charset, int length) {
        if (index < 0) throw new IllegalArgumentException("Negative index: " + index);
        long total = totalSpace(charset, length);
        if (index >= total) throw new IllegalArgumentException("Index out of range: " + index);

        char[] out = new char[length];
        for (int i = length - 1; i >= 0; i--) {
            out[i] = charset.charAt((int) (index % charset.length()));
            index /= charset.length();
        }
        return new String(out);
    }

    /**
     * Converts a candidate string back to its global index.
     * @throws IllegalArgumentException if any character is not in the charset
     *         or the length does not match.
     */
    public static long stringToIndex(String candidate, String charset, int length) {
        if (candidate == null || candidate.length() != length) {
            throw new IllegalArgumentException("Candidate length must be " + length
                    + ", was " + (candidate == null ? null : candidate.length()));
        }
        long index = 0;
        for (int i = 0; i < length; i++) {
            int digit = charset.indexOf(candidate.charAt(i));
            if (digit < 0) {
                throw new IllegalArgumentException("Character '" + candidate.charAt(i)
                        + "' not in charset");
            }
            index = Math.multiplyExact(index, charset.length());
            index += digit;
        }
        return index;
    }

    /**
     * Odometer-style increment: advance the last character and carry, O(1)
     * amortized. Used by HashTask to generate candidates without re-deriving
     * each index from scratch.
     *
     * @return the next candidate, or null if {@code candidate} is the last
     *         possible string in the keyspace (e.g. "99999").
     */
    public static String odometerIncrement(String candidate, String charset) {
        char[] chars = candidate.toCharArray();
        for (int i = chars.length - 1; i >= 0; i--) {
            int pos = charset.indexOf(chars[i]);
            if (pos + 1 < charset.length()) {
                chars[i] = charset.charAt(pos + 1);
                return new String(chars);
            }
            chars[i] = charset.charAt(0);
        }
        return null;
    }

    /** Validates a candidate: correct length and every character in the charset. */
    public static boolean isValidCandidate(String candidate, String charset, int length) {
        if (candidate == null || candidate.length() != length) return false;
        for (int i = 0; i < length; i++) {
            if (charset.indexOf(candidate.charAt(i)) < 0) return false;
        }
        return true;
    }

    /** Parses a 64-hex-char SHA-256 digest. Throws on malformed input. */
    public static byte[] hexToBytes(String hex) {
        if (hex == null || hex.length() != 64) {
            throw new IllegalArgumentException("SHA-256 hex digest must be 64 chars, was "
                    + (hex == null ? null : hex.length()));
        }
        byte[] out = new byte[32];
        for (int i = 0; i < 32; i++) {
            int hi = Character.digit(hex.charAt(2 * i), 16);
            int lo = Character.digit(hex.charAt(2 * i + 1), 16);
            if (hi < 0 || lo < 0) throw new IllegalArgumentException("Non-hex character in digest");
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }
}
