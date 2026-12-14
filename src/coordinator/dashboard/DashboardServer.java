package coordinator.dashboard;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import common.Constants;

/**
 * The read-only web dashboard (JDK http server, no dependencies).
 *
 *   /            the page          /app.js, /style.css  its assets
 *   /api/status  live state as JSON, polled every second
 *
 * Every handler catches its own errors and answers 500, so a broken
 * dashboard can never take the Coordinator down.
 */
public final class DashboardServer {

    public static final int DASHBOARD_PORT = Constants.DASHBOARD_PORT;

    private final MonitorService monitor;
    private HttpServer server;

    public DashboardServer(MonitorService monitor) {
        this.monitor = monitor;
    }

    public void start() {
        try {
            server = HttpServer.create(new InetSocketAddress(DASHBOARD_PORT), 0);
            server.createContext("/api/status", this::handleStatus);
            server.createContext("/", this::handleStatic);
            server.setExecutor(null); // one thread per request
            server.start();
            System.out.println("[dashboard] listening on http://0.0.0.0:" + DASHBOARD_PORT + "/");
        } catch (IOException e) {
            throw new IllegalStateException(
                    "dashboard port " + DASHBOARD_PORT + " unavailable: " + e, e);
        }
    }

    public void stop() {
        if (server != null) {
            try {
                server.stop(0);
            } catch (Throwable t) {
                System.out.println("[dashboard] stop warning: " + t);
            }
            server = null;
        }
    }

    /** GET /api/status — the JSON snapshot. */
    private void handleStatus(HttpExchange exchange) {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendText(exchange, 405, "method not allowed");
                return;
            }
            String json = monitor.snapshot();
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        } catch (Throwable t) {
            try {
                sendText(exchange, 500, "internal error: " + t);
            } catch (IOException ignored) {
            }
        }
    }

    /** /, /index.html, /app.js, /style.css — the static files. */
    private void handleStatic(HttpExchange exchange) {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendText(exchange, 405, "method not allowed");
                return;
            }
            String path = exchange.getRequestURI().getPath();
            String file;
            String contentType;
            if ("/".equals(path) || "/index.html".equals(path)) {
                file = "index.html";
                contentType = "text/html; charset=utf-8";
            } else if ("/app.js".equals(path)) {
                file = "app.js";
                contentType = "application/javascript; charset=utf-8";
            } else if ("/style.css".equals(path)) {
                file = "style.css";
                contentType = "text/css; charset=utf-8";
            } else {
                sendText(exchange, 404, "not found");
                return;
            }
            byte[] page = loadStatic(file);
            if (page == null && file.equals("index.html")) {
                page = fallbackPage().getBytes(StandardCharsets.UTF_8);
            }
            if (page == null) {
                sendText(exchange, 404, "not found");
                return;
            }
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(200, page.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(page);
            }
        } catch (Throwable t) {
            try {
                sendText(exchange, 500, "internal error: " + t);
            } catch (IOException ignored) {
            }
        }
    }

    private static void sendText(HttpExchange exchange, int code, String text)
            throws IOException {
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(code, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private static byte[] loadStatic(String file) {
        try {
            return Files.readAllBytes(Path.of("web_dashboard", file));
        } catch (Exception e) {
            return null;
        }
    }

    private static String fallbackPage() {
        return "<!doctype html><meta charset=utf-8><title>Dashboard</title>"
                + "<h1>Distributed SHA-256 Password Cracker</h1>"
                + "<p>Static UI folder not found next to the running coordinator."
                + " Run from the repo root (or copy web_dashboard/ here)."
                + " API still available at /api/status.</p>";
    }
}
