package common;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

/**
 * System settings shared by Coordinator and Worker.
 *
 * <p>Configuration is gathered interactively from the console (manual input)
 * rather than from command-line arguments, so the coordinator can be launched
 * with no arguments and the operator is prompted for each value with a sane
 * default pre-filled.
 *
 * <p>Values collected (with defaults):
 * <pre>
 *   target       64-hex SHA-256 digest to match (required)
 *   charset      abcdefghijklmnopqrstuvwxyz0123456789 (default)
 *   length       5 (default)
 *   port         9000 (default)
 *   chunk-window 10  seconds of hashing per chunk at measured rate
 *   lease-timeout 30000 ms a chunk may go un-acknowledged by heartbeat
 * </pre>
 *
 * Validation happens at construction time so a bad configuration is rejected
 * before any socket is opened.
 */
public final class Configuration {

    public final String target;
    public final byte[] targetBytes;
    public final String charset;
    public final int passwordLength;
    public final int serverPort;
    public final int chunkWindowSec;
    public final long leaseTimeoutMs;

    public final long totalSpace;

    private Configuration(String target, String charset, int passwordLength,
                          int serverPort, int chunkWindowSec, long leaseTimeoutMs) {
        this.target = target;
        this.targetBytes = Keyspace.hexToBytes(target);
        this.charset = charset;
        this.passwordLength = passwordLength;
        this.serverPort = serverPort;
        this.chunkWindowSec = chunkWindowSec;
        this.leaseTimeoutMs = leaseTimeoutMs;
        this.totalSpace = Keyspace.totalSpace(charset, passwordLength); // may throw
    }

    /**
     * Prompt the operator for a full configuration, pre-filling each prompt
     * with the suggested default (press Enter to accept).
     *
     * @param in   where to read answers from the operator
     * @param out  where to print the prompts
     * @throws IllegalArgumentException with a clear message on any invalid input.
     */
    public static Configuration fromConsole(BufferedReader in, PrintStream out) {
        String target = "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145";
        while (target.isEmpty()) {
            target = prompt(out, in, "SHA-256 target (64 hex chars)", "");
            if (target.isEmpty()) out.println("  -> target is required, please enter a 64-hex SHA-256 digest");
        }
        String charset =  "abcdefghijklmnopqrstuvwxyz0123456789";
        int length     = 5;
        int port       = 9000;
        int chunkSec   = 10;
        long leaseMs   = 30_000L;
        return create(target, charset, length, port, chunkSec, leaseMs);
    }

    public static Configuration create(String target, String charset, int length,
                                       int port, int chunkWindowSec, long leaseTimeoutMs) {
        if (target == null) throw new IllegalArgumentException("Missing target (SHA-256 hex digest)");
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset must not be empty");
        }
        // Reject duplicate characters: they make the mixed-radix mapping ambiguous.
        boolean[] seen = new boolean[65536];
        for (int i = 0; i < charset.length(); i++) {
            char c = charset.charAt(i);
            if (seen[c]) throw new IllegalArgumentException("Charset contains duplicate character: " + c);
            seen[c] = true;
        }
        if (length <= 0) throw new IllegalArgumentException("Password length must be positive");
        if (port < 1 || port > 65535) throw new IllegalArgumentException("Invalid port: " + port);
        if (chunkWindowSec < 1) throw new IllegalArgumentException("Chunk window must be >= 1 second");
        if (leaseTimeoutMs < 1_000) throw new IllegalArgumentException("Lease timeout must be >= 1000 ms");
        return new Configuration(target, charset, length, port, chunkWindowSec, leaseTimeoutMs);
    }

    /** @return the target digest as lowercase hex (the original string). */
    public String targetHex() {
        return target;
    }

    // ------------------------------------------------------------------
    // Interactive prompt helpers
    // ------------------------------------------------------------------

    private static String prompt(PrintStream out, BufferedReader in,
                                 String label, String def) {
        out.printf("%s [%s]: ", label, def.isEmpty() ? "-" : def);
        out.flush();
        String value;
        try {
            value = in.readLine();
        } catch (IOException e) {
            throw new IllegalArgumentException("Failed to read input for " + label, e);
        }
        if (value == null) {
            if (def.isEmpty()) {
                throw new IllegalArgumentException("No input available for required value: " + label);
            }
            return def; // end of stream: accept the default
        }
        if (value.trim().isEmpty()) return def; // Enter pressed: accept the default
        return value.trim();
    }

    private static int promptInt(PrintStream out, BufferedReader in,
                                 String label, int def, int min, int max) {
        while (true) {
            out.printf("%s [%d]: ", label, def);
            out.flush();
            String raw;
            try {
                raw = in.readLine();
            } catch (IOException e) {
                throw new IllegalArgumentException("Failed to read input for " + label, e);
            }
            if (raw == null) raw = "";
            raw = raw.trim();
            if (raw.isEmpty()) {
                return def;
            }
            int n;
            try {
                n = Integer.parseInt(raw);
            } catch (NumberFormatException e) {
                out.println("  -> please enter an integer");
                continue;
            }
            if (n < min || n > max) {
                out.println("  -> must be in [" + min + ", " + max + "]");
                continue;
            }
            return n;
        }
    }

    private static long promptLong(PrintStream out, BufferedReader in,
                                   String label, long def, long min, long max) {
        while (true) {
            out.printf("%s [%d]: ", label, def);
            out.flush();
            String raw;
            try {
                raw = in.readLine();
            } catch (IOException e) {
                throw new IllegalArgumentException("Failed to read input for " + label, e);
            }
            if (raw == null) raw = "";
            raw = raw.trim();
            if (raw.isEmpty()) {
                return def;
            }
            long n;
            try {
                n = Long.parseLong(raw);
            } catch (NumberFormatException e) {
                out.println("  -> please enter an integer");
                continue;
            }
            if (n < min || n > max) {
                out.println("  -> must be in [" + min + ", " + max + "]");
                continue;
            }
            return n;
        }
    }
}
