package coordinator;

import common.Constants;
import coordinator.dashboard.DashboardServer;
import coordinator.dashboard.MonitorService;

import java.io.IOException;

/**
 * Wires all the parts together and runs until the run is over.
 *
 * After the password is found the process stays up so the result can still
 * be read from the web dashboard; Ctrl+C ends it. When the keyspace runs
 * out with no match, it shuts itself down.
 */
public final class CoordinatorMain {

    /**
     * Touches the search configuration (this is what triggers class
     * initialization of Constants, if it has not happened yet) and turns a
     * bad value into a clean error message + exit code 2 instead of a
     * stack trace.
     */
    private static void validateOrExit() {
        try {
            String problem = Constants.validateSearchConfig();
            if (problem != null) {
                fail(problem);
            }
        } catch (ExceptionInInitializerError
                 | IllegalStateException
                 | ArithmeticException
                 | IllegalArgumentException e) {
            // A value in Constants.java that fails during class
            // initialization (bad target hex, empty/duplicate charset,
            // negative length, keyspace overflow) lands here.
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            fail(describe(cause));
        }
    }

    /** Turns a configuration failure into a message a human can act on. */
    private static String describe(Throwable t) {
        if (t instanceof ArithmeticException) {
            return "the keyspace (N^L) does not fit in a 64-bit counter — "
                   + "reduce the charset size or the password length";
        }
        return t.getMessage() == null ? t.toString() : t.getMessage();
    }

    private static void fail(String problem) {
        System.err.println("Configuration error: " + problem);
        System.err.println("Fix the value in src/common/Constants.java and restart.");
        System.exit(2);
    }

    public static void main(String[] args) {
        validateOrExit();

        System.out.println("=== Distributed SHA-256 Cracker — COORDINATOR ===");

        System.out.println();
        System.out.println("[config] target=" + Constants.TARGET_HEX);
        System.out.println("[config] charset=" + Constants.CHARSET + " length=" + Constants.PASSWORD_LENGTH
                + " keyspace=" + Constants.TOTAL_SPACE);
        System.out.println("[config] port=" + Constants.WORKER_PORT
                + " chunkWindow=" + Constants.CHUNK_WINDOW_SEC + "s"
                + " leaseTimeout=" + Constants.LEASE_TIMEOUT_MS + "ms");

        CoordinatorState state = new CoordinatorState();
        WorkerRegistry registry = new WorkerRegistry();
        ChunkManager chunks = new ChunkManager(registry, state);
        Broadcaster broadcaster = new Broadcaster(registry);
        ResultManager results = new ResultManager(registry, chunks, state, broadcaster);
        NetworkServer server = new NetworkServer(registry, chunks,
                results, state, broadcaster);
        HeartbeatMonitor monitor = new HeartbeatMonitor(chunks, registry);
        MonitorService monitorService = new MonitorService(registry, chunks, state, Constants.TARGET_HEX);
        DashboardServer dashboardServer = new DashboardServer(monitorService);

        // A dashboard failure must never crash or stop the Coordinator:
        // if its port is busy the Coordinator simply runs without it.
        boolean dashboardUp = true;
        try {
            dashboardServer.start();
        } catch (Exception | LinkageError e) {
            dashboardUp = false;
            System.err.println("[dashboard] unavailable (" + e
                    + ") — continuing without the dashboard");
        }
        state.toRunning();
        monitor.start();
        monitorService.start();

        final long finishedAt = System.currentTimeMillis();
        Thread acceptThread = new Thread(() -> {
            try {
                server.startAndAccept();
            } catch (IOException e) {
                if (state.isTerminal()) {
                    System.out.println("[server] accept loop closed (shut down)");
                } else {
                    System.err.println("[server] fatal: " + e);
                    System.exit(1);
                }
            }
        }, "accept-loop");
        acceptThread.setDaemon(true);
        acceptThread.start();

        // Wait here (printing progress) until the run is over.
        while (!state.isTerminal()) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            printStatusLine(registry, chunks);
        }
        System.out.printf("[timing] took %d ms to reach terminal state%n",
                System.currentTimeMillis() - finishedAt);

        if (state.current() == CoordinatorState.State.FINISHED_NOT_FOUND) {
            server.broadcastFinished(false);
        }

        if (state.current() == CoordinatorState.State.FINISHED_FOUND) {
            // Sleep forever (Ctrl+C ends it) so the result stays visible
            // in the web dashboard.
            final String found = state.foundCandidate();
            System.out.println();
            System.out.println("=== PASSWORD FOUND: " + found
                    + " (by " + state.foundByWorker() + ") ===");
            if (dashboardUp) {
                System.out.println("Dashboard remains available at http://<host>:" + Constants.DASHBOARD_PORT + "/");
            }
            System.out.println("Press Ctrl+C to exit.");
            try {
                Thread.sleep(Long.MAX_VALUE);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            // Woken up — fall through to shut down.
        }
        shutdownQuietly(server, monitor, results, registry, state, chunks,
                monitorService, dashboardServer);
    }

    private static void printStatusLine(WorkerRegistry registry, ChunkManager chunks) {
        long now = System.currentTimeMillis();
        StringBuilder sb = new StringBuilder();
        for (WorkerInfo w : registry.all()) {
            if (sb.length() > 0) sb.append(", ");
            long ago = now - w.lastHeartbeatMs;
            sb.append(w.workerId).append(": rate=").append(w.measuredRate)
              .append(" hb=").append(ago).append("ms");
        }
        System.out.printf("[status] workers=%d progress=%.4f%% | %s%n",
                registry.size(), chunks.progress(), sb);
    }

    private static void shutdownQuietly(NetworkServer server, HeartbeatMonitor monitor,
                                        ResultManager results, WorkerRegistry registry,
                                        CoordinatorState state, ChunkManager chunks,
                                        MonitorService monitorService,
                                        DashboardServer dashboardServer) {
        monitorService.stop();
        dashboardServer.stop();
        monitor.stop();
        results.shutdown();
        server.stop();
        for (WorkerInfo w : registry.all()) {
            if (w.socket != null) {
                try { w.socket.close(); } catch (IOException ignored) { }
            }
        }
        System.out.println("=== COORDINATOR SHUTTING DOWN ===");
        System.out.printf("[final] state=%s found=%s%n",
                state.current(),
                state.foundCandidate() != null ? state.foundCandidate() : "none");
        System.out.printf("[final] progress=%.4f%% totalSpace=%d%n",
                chunks.progress(), chunks.totalSpace());
        System.exit(0);
    }
}
