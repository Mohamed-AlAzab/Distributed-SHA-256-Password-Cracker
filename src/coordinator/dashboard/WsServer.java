package coordinator.dashboard;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/**
 * Minimal RFC 6455 WebSocket server on top of a raw {@link Socket}.
 *
 * JDK-only (no web-socket library). Supports:
 *   - the HTTP upgrade handshake (Sec-WebSocket-Accept via SHA-1 + Base64),
 *   - reading masked client text frames (unmask + decode), answering Ping
 *     with Pong, and handling Close.
 *   - the caller broadcasts unmasked text frames to the client (single
 *     dedicated writer per socket in DashboardServer).
 *
 * A 1 MiB frame cap stops a fault client from forcing a large allocation;
 * oversized frames trigger a Close.
 */
public final class WsServer {

    static final long MAX_FRAME = 1 << 20; // 1 MiB
    static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int OP_CONT = 0x0, OP_TEXT = 0x1, OP_BIN = 0x2,
            OP_CLOSE = 0x8, OP_PING = 0x9, OP_PONG = 0xA;

    /** Receives one unmasked client text frame. */
    public interface Handler {
        void onFrame(String text);
    }

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private volatile boolean open = true;

    private WsServer(Socket socket) {
        this.socket = socket;
        try {
            this.in = socket.getInputStream();
            this.out = socket.getOutputStream();
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(45_000); // idle guard; ping frames keep it alive
        } catch (IOException e) {
            throw new IllegalStateException("socket not usable after upgrade: " + e, e);
        }
    }

    // ------------------------------------------------------------------
    // Handshake
    // ------------------------------------------------------------------

    /**
     * Perform the upgrade handshake over the socket.
     * @return the live connection, or null when the request is not a valid
     *         WebSocket upgrade (socket is closed by the caller).
     */
    public static WsServer accept(Socket socket) throws IOException {
        byte[] head = readRequestHead(socket);
        if (handshake(head, socket.getOutputStream())) {
            return new WsServer(socket);
        }
        closeQuietly(socket);
        return null;
    }

    /**
     * Upgrade a socket whose request head was already read by the caller
     * (avoids re-reading the stream). Same contract as {@link #accept}.
     */
    public static WsServer upgradeWithHead(Socket socket, byte[] head) throws IOException {
        if (handshake(head, socket.getOutputStream())) {
            return new WsServer(socket);
        }
        closeQuietly(socket);
        return null;
    }

    /** Reads up to the end-of-headers of the HTTP request (max 8 KiB). */
    private static byte[] readRequestHead(Socket socket) throws IOException {
        InputStream is = socket.getInputStream();
        byte[] buf = new byte[8192];
        int n = 0;
        int b1 = -1, b2 = -1, b3 = -1, b4 = -1;
        while (n < buf.length) {
            int c = is.read();
            if (c == -1) return null;
            buf[n++] = (byte) c;
            b4 = b3; b3 = b2; b2 = b1; b1 = c;
            if (b1 == '\n' && b2 == '\r' && b3 == '\n' && b4 == '\r') return java.util.Arrays.copyOf(buf, n);
        }
        return null;
    }

    /** Parses the request head and writes the 101 response. @return true on success. */
    static boolean handshake(byte[] head, OutputStream out) throws IOException {
        if (head == null || head.length < 4) { reject(out, "400 Bad Request"); return false; }
        String req = new String(head, StandardCharsets.US_ASCII);
        String key = null;
        boolean isUpgrade = false;
        for (String line : req.split("\r\n")) {
            int ix = line.indexOf(':');
            if (ix <= 0) continue;
            String name = line.substring(0, ix).trim();
            String val = line.substring(ix + 1).trim();
            if (name.equalsIgnoreCase("Upgrade")) isUpgrade = val.toLowerCase().contains("websocket");
            else if (name.equalsIgnoreCase("Sec-WebSocket-Key")) key = val;
        }
        if (!isUpgrade || key == null) { reject(out, "400 Bad Request"); return false; }

        String acceptHex = null;
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1"); // legitimate RFC 6455 use
            byte[] digest = sha1.digest((key + WS_GUID).getBytes(StandardCharsets.US_ASCII));
            acceptHex = Base64.getEncoder().encodeToString(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 unavailable (required for WS handshake)", e);
        }
        out.write(("HTTP/1.1 101 Switching Protocols\r\n" +
                "Upgrade: websocket\r\n" +
                "Connection: Upgrade\r\n" +
                "Sec-WebSocket-Accept: " + acceptHex + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        out.flush();
        return true;
    }

    private static void reject(OutputStream out, String reason) throws IOException {
        out.write(("HTTP/1.1 " + reason + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }

    /** Verifies the Sec-WebSocket-Accept value for a given key (used by smoke tests). */
    static String expectedAccept(String key) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            return Base64.getEncoder().encodeToString(
                    sha1.digest((key + WS_GUID).getBytes(StandardCharsets.US_ASCII)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // ------------------------------------------------------------------
    // Reader loop (one thread per client)
    // ------------------------------------------------------------------

    /**
     * Reads frames until close/EOF. Decodes text frames and feeds them to the
     * handler; answers Pings; honors Close. Must be called from its own thread.
     */
    public void startReader(Handler handler) {
        try {
            while (open) {
                int b0 = in.read();
                if (b0 == -1) break;
                int b1 = in.read();
                if (b1 == -1) break;
                int fin = (b0 & 0x80) >> 7;
                int op = b0 & 0x0F;
                boolean masked = (b1 & 0x80) != 0;
                long len = b1 & 0x7F;
                if (len == 126) len = read16();
                else if (len == 127) len = read64();
                if (len > MAX_FRAME) { sendClose(1009, "frame too large"); return; }

                byte[] mask = new byte[4];
                if (masked) readFully(mask);
                byte[] payload = new byte[(int) len];
                if (len > 0) {
                    readFully(payload);
                    if (masked) for (int i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
                }

                switch (op) {
                    case OP_TEXT:
                    case OP_BIN:
                    case OP_CONT:
                        if (fin != 0) handler.onFrame(new String(payload, StandardCharsets.UTF_8));
                        break;
                    case OP_PING:
                        sendFrame(OP_PONG, payload);
                        break;
                    case OP_PONG:
                        break;
                    case OP_CLOSE:
                        sendClose(1000, "");
                        open = false;
                        return;
                    default:
                        // reserved control opcode: ignore
                        break;
                }
            }
        } catch (IOException e) {
            open = false;
        } finally {
            open = false;
            closeQuietly(socket);
        }
    }

    // ------------------------------------------------------------------
    // Writer helpers (called by the dedicated broadcast writer thread)
    // ------------------------------------------------------------------

    /** Sends a text frame (server -> client must be unmasked). */
    public synchronized void sendText(String text) {
        if (!open) return;
        try {
            sendFrame(OP_TEXT, text.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {
            open = false;
        }
    }

    private void sendFrame(int opcode, byte[] payload) throws IOException {
        byte[] head = new byte[2 + (payload.length < 126 ? 0 : 126 == payload.length ? 2 : 10)];
        if (payload.length < 126) {
            head = new byte[]{(byte) (0x80 | opcode), (byte) payload.length};
        } else if (payload.length <= 0xFFFF) {
            head = new byte[]{(byte) (0x80 | opcode), (byte) 126,
                    (byte) (payload.length >>> 8), (byte) payload.length};
        } else {
            head = new byte[]{(byte) (0x80 | opcode), (byte) 127,
                    0, 0, 0, 0, 0, 0, 0, 0};
            long n = payload.length;
            for (int i = 7; i >= 0; i--) head[8 + i] = (byte) (n >>> (8 * i));
        }
        out.write(head);
        if (payload.length > 0) out.write(payload);
        out.flush();
    }

    private void sendClose(int code, String reason) {
        try {
            byte[] r = reason.getBytes(StandardCharsets.UTF_8);
            byte[] payload = new byte[2 + r.length];
            payload[0] = (byte) (code >>> 8);
            payload[1] = (byte) code;
            System.arraycopy(r, 0, payload, 2, r.length);
            boolean wasOpen = open;
            sendFrame(OP_CLOSE, payload);
            if (wasOpen) open = false;
        } catch (IOException ignored) {}
    }

    public boolean isOpen() {
        return open;
    }

    public void close() {
        open = false;
        closeQuietly(socket);
    }

    private long read16() throws IOException {
        int a = in.read(), b = in.read();
        if (a == -1 || b == -1) throw new IOException("truncated length16");
        return ((a & 0xFFL) << 8) | (b & 0xFFL);
    }

    private long read64() throws IOException {
        long v = 0;
        for (int i = 0; i < 8; i++) {
            int c = in.read();
            if (c == -1) throw new IOException("truncated length64");
            v = (v << 8) | (c & 0xFFL);
        }
        return v;
    }

    private void readFully(byte[] buf) throws IOException {
        int off = 0;
        while (off < buf.length) {
            int n = in.read(buf, off, buf.length - off);
            if (n == -1) throw new IOException("premature EOF");
            off += n;
        }
    }

    private static void closeQuietly(Socket s) {
        try { s.close(); } catch (IOException ignored) {}
    }
}
