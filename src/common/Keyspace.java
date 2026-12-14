package common;

/**
 * The search space is [0, N^L): a candidate is just an index written
 * in base N with the charset as digits. "aaaaa" is 0, "99999" is last.
 * These are the helpers to move between the two views.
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

    /** N^length, with an overflow check at every step. */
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
     * Like a car's odometer: bump the last character, carry when it wraps.
     * Much faster than turning each index back into a string.
     *
     * @return the next candidate, or null if this was the last one.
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

    /** True if the string is a valid candidate: right length, only charset chars. */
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
