package coordinator.dashboard;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Serves the dashboard over HTTP on a dedicated port (9001), fully
 * separated from the worker TCP protocol port.
 *
 * Routes:
 *   GET /            - static dashboard page (web_dashboard/ folder,
 *                       embedded fallback if the folder is absent)
 *   GET /app.js, /style.css - static assets from web_dashboard/
 *   GET /api/status  - JSON snapshot (initial state + polling fallback)
 *   upgrade on /ws   - WebSocket (RFC 6455, WsServer), 1-second broadcast
 *
 * JDK-only and self-contained: a plain ServerSocket plus a deliberately tiny
 * HTTP/1.1 parser (GET + the headers we need). No external library, no
 * reflection into JDK internals. The MonitorService is the single source of
 * truth; this class only answers HTTP requests and calls snapshot().
 */
public final class DashboardServer {

    /** Dashboard HTTP/WS port; the worker protocol keeps its own port. */
    public static final int DASHBOARD_PORT = 9001;
    private static final long BROADCAST_INTERVAL_MS = 1000;
    private static final int MAX_WS_CLIENTS = 64;
    private static final int MAX_REQUEST_HEAD = 8192;

    private final MonitorService monitor;
    private final ServerSocket serverSocket;
    private final ScheduledExecutorService publisher;
    private final List<WsServer> clients = new ArrayList<>();
    private volatile boolean running = true;

    public DashboardServer(MonitorService monitor) {
        this.monitor = monitor;
        try {
            ServerSocket ss = new ServerSocket(); // unbound until bind()
            ss.setReuseAddress(true);
            ss.bind(new java.net.InetSocketAddress(DASHBOARD_PORT));
            this.serverSocket = ss;
        } catch (IOException e) {
            throw new IllegalStateException(
                    "dashboard port " + DASHBOARD_PORT + " unavailable: " + e, e);
        }
        this.publisher = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "dashboard-broadcaster");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        Thread accept = new Thread(this::acceptLoop, "dashboard-accept");
        accept.setDaemon(true);
        accept.start();
        publisher.scheduleAtFixedRate(this::publishTick,
                BROADCAST_INTERVAL_MS, BROADCAST_INTERVAL_MS, TimeUnit.MILLISECONDS);
        System.out.println("[dashboard] listening on http://0.0.0.0:" + DASHBOARD_PORT + "/");
    }

    public void stop() {
        running = false;
        publisher.shutdownNow();
        try { serverSocket.close(); } catch (IOException ignored) {}
        synchronized (clients) {
            for (WsServer c : clients) c.close();
            clients.clear();
        }
    }

    // ------------------------------------------------------------------
    // Accept loop and tiny HTTP/1.1 handling
    // ------------------------------------------------------------------

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = serverSocket.accept();
                Thread t = new Thread(() -> handleOne(s), "dashboard-conn");
                t.setDaemon(true);
                t.start();
            } catch (IOException e) {
                if (running) System.err.println("[dashboard] accept error: " + e);
                else break;
            }
        }
    }

    private void handleOne(Socket socket) {
        boolean upgraded = false;
        try {
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(30_000);
            byte[] head = readHead(socket.getInputStream());
            if (head == null) { socket.close(); return; }
            String req = new String(head, StandardCharsets.ISO_8859_1);
            OutputStream out = socket.getOutputStream();
            String path = pathOf(req);
            if (req.startsWith("GET ") && path.equals("/ws")
                    && header(req, "Upgrade").contains("websocket")) {
                WsServer ws = WsServer.upgradeWithHead(socket, head);
                if (ws == null) { return; }
                synchronized (clients) {
                    if (clients.size() >= MAX_WS_CLIENTS) { ws.close(); return; }
                    clients.add(ws);
                }
                System.out.println("[dashboard] ws client connected ("
                        + clients.size() + " total)");
                Thread reader = new Thread(() -> ws.startReader(t -> {
                }), "ws-reader");
                reader.setDaemon(true);
                reader.start();
                ws.sendText(monitor.snapshot());
                reader.join();
                synchronized (clients) {
                    clients.remove(ws);
                }
                System.out.println("[dashboard] ws client disconnected");
                upgraded = true;
                return;
            }
            if (!req.startsWith("GET ")) {
                writeText(out, 405, "method not allowed");
                return;
            }
            if ("/api/status".equals(path)) {
                writeBytes(out, 200, "application/json",
                        monitor.snapshot().getBytes(StandardCharsets.UTF_8));
                return;
            }
            if (path.equals("/") || path.equals("/index.html")) {
                byte[] page = loadStatic("index.html");
                if (page == null) writeText(out, 404, "not found");
                else writeBytes(out, 200, "text/html", page);
                return;
            }
            if (path.equals("/app.js")) {
                byte[] js = loadStatic("app.js");
                if (js == null) writeText(out, 404, "not found");
                else writeBytes(out, 200, "application/javascript", js);
                return;
            }
            if (path.equals("/style.css")) {
                byte[] css = loadStatic("style.css");
                if (css == null) writeText(out, 404, "not found");
                else writeBytes(out, 200, "text/css", css);
                return;
            }
            writeText(out, 404, "not found");
        } catch (Throwable t) {
            System.err.println("[dashboard] conn handler error: " + t);
        } finally {
            if (!upgraded) {
                try { socket.close(); } catch (IOException ignored) {}
            }
        }
    }

    // ------------------------------------------------------------------
    // Broadcast
    // ------------------------------------------------------------------

    private void publishTick() {
        if (!running) return;
        String json;
        try { json = monitor.snapshot(); }
        catch (Throwable t) { return; }
        synchronized (clients) {
            for (WsServer c : clients) {
                if (!c.isOpen()) continue;
                c.sendText(json);
            }
            clients.removeIf(c -> !c.isOpen());
        }
    }

    // ------------------------------------------------------------------
    // Tiny HTTP/1.1 helpers
    // ------------------------------------------------------------------

    private static void writeBytes(OutputStream out, int code,
                                   String contentType, byte[] body)
            throws IOException {
        out.write(statusLine(code));
        out.write(("Content-Type: " + contentType + "\r\n").getBytes(StandardCharsets.US_ASCII));
        out.write(("Content-Length: " + body.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        out.write("Connection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        out.write(body);
        out.flush();
    }

    private static void writeText(OutputStream out, int code, String text)
            throws IOException {
        writeBytes(out, code, "text/plain", text.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] statusLine(int code) {
        String reason = code == 200 ? "OK" : (code == 404 ? "Not Found" : "Method Not Allowed");
        return ("HTTP/1.1 " + code + " " + reason + "\r\n").getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] readHead(InputStream in) throws IOException {
        byte[] buf = new byte[MAX_REQUEST_HEAD];
        int n = 0, b1 = -1, b2 = -1, b3 = -1, b4 = -1;
        while (n < buf.length) {
            int c = in.read();
            if (c == -1) return null;
            buf[n++] = (byte) c;
            b4 = b3; b3 = b2; b2 = b1; b1 = c;
            if (b1 == '\n' && b2 == '\r' && b3 == '\n' && b4 == '\r') {
                return java.util.Arrays.copyOf(buf, n);
            }
        }
        return null;
    }

    private static String methodOf(String req) {
        int sp = req.indexOf(' ');
        return sp > 0 ? req.substring(0, sp) : "";
    }

    private static String pathOf(String req) {
        int sp = req.indexOf(' ');
        int sp2 = req.indexOf(' ', sp + 1);
        if (sp <= 0 || sp2 < 0) return "";
        String p = req.substring(sp + 1, sp2).trim();
        int q = p.indexOf('?');
        return q >= 0 ? p.substring(0, q) : p;
    }

    private static String header(String req, String name) {
        for (String line : req.split("\r\n")) {
            int ix = line.indexOf(':');
            if (ix <= 0) continue;
            if (line.substring(0, ix).trim().equalsIgnoreCase(name)) {
                return line.substring(ix + 1).trim();
            }
        }
        return "";
    }

    // ------------------------------------------------------------------
    // Static file loading
    // ------------------------------------------------------------------

    private static byte[] loadStatic(String file) {
        Path p = Path.of("web_dashboard", file);
        try {
            return Files.readAllBytes(p);
        } catch (Exception e) {
            return fallbackPage(file);
        }
    }

    private static byte[] fallbackPage(String file) {
        if ("index.html".equals(file)) {
            String html = "<!doctype html><meta charset=utf-8><title>Dashboard</title>"
                    + "<h1>Distributed SHA-256 Password Cracker</h1>"
                    + "<p>Static UI folder not found next to the running coordinator."
                    + " Run from the repo root (or copy web_dashboard/ here)."
                    + " API still available at /api/status.</p>";
            return html.getBytes(StandardCharsets.UTF_8);
        }
        return null;
    }
}
