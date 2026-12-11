package common;

/**
 * Helpers for the search space. The whole keyspace is the interval
 * [0, N^L) where N is the charset size and L the password length: a
 * candidate is just an index written in base N with the charset as
 * digits, so "aaaaa" is index 0 and "99999" (with the default charset)
 * is the last index.
 */
public final class Keyspace {

    private Keyspace() {}

    /** N^L, or ArithmeticException if the product overflows a long. */
    public static long totalSpace(String charset, int length) {
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset must not be null or empty");
        }
        if (length <= 0) {
            throw new IllegalArgumentException("Password length must be positive, was " + length);
        }
        return powExact(charset.length(), length);
    }

    /** N^length, multiplying with overflow checks at every step. */
    private static long powExact(long base, int exp) {
        long result = 1;
        for (int i = 0; i < exp; i++) {
            result = Math.multiplyExact(result, base);
        }
        return result;
    }

    /** Index -> candidate string, using the charset as digits. */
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

    /** Candidate string -> index, or an exception if it is not a valid candidate. */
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
     * Odometer-style next candidate: bump the last character and carry,
     * O(1) amortized — much cheaper than re-deriving each index from scratch.
     *
     * @return the next candidate, or null if this one is the last one
     *         possible ("99999" with the default charset).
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

    /** Right length and every character in the charset. */
    public static boolean isValidCandidate(String candidate, String charset, int length) {
        if (candidate == null || candidate.length() != length) return false;
        for (int i = 0; i < length; i++) {
            if (charset.indexOf(candidate.charAt(i)) < 0) return false;
        }
        return true;
    }

    /** 64-hex-char SHA-256 digest -> raw bytes. */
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
