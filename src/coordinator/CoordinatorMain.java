package coordinator;

import common.Configuration;
import coordinator.dashboard.DashboardServer;
import coordinator.dashboard.MonitorService;

import java.io.IOException;

/**
 * Entry point of the Coordinator process.
 *
 * Wiring (dependency order matters — every component gets its collaborators
 * through the constructor, no globals):
 *
 *   Configuration  (validated, keyspace computed)
 *     -> CoordinatorState
 *     -> WorkerRegistry
 *     -> ChunkManager      (lock owner)
 *     -> Broadcaster
 *     -> ResultManager     (FOUND validation + global stop)
 *     -> NetworkServer     (accept loop, one handler thread per Worker)
 *     -> HeartbeatMonitor  (deadline checker -> ChunkManager)
 *     -> dashboard.MonitorService + dashboard.DashboardServer
 *            (real-time web dashboard on port 9001, read-only)
 *
 * Runs until the state machine reaches FINISHED_FOUND or FINISHED_NOT_FOUND.
 * On FINISHED_FOUND the process stays alive (dashboard on :9001 remains
 * reachable so the found password can be viewed in the web UI); the
 * operator ends it with Ctrl+C. On FINISHED_NOT_FOUND it shuts down.
 * Worker connections are daemon threads and die with the JVM.
 */
public final class CoordinatorMain {

    public static void main(String[] args) {
        System.out.println("=== Distributed SHA-256 Cracker — COORDINATOR ===");
        System.out.println("Configuration is entered interactively (press Enter to accept a default).");
        System.out.println();

        Configuration conf;
        try {
            java.io.BufferedReader in = new java.io.BufferedReader(
                    new java.io.InputStreamReader(System.in, java.nio.charset.StandardCharsets.UTF_8));
            conf = Configuration.fromConsole(in, System.out);
        } catch (IllegalArgumentException e) {
            System.err.println("Configuration error: " + e.getMessage());
            System.exit(2);
            return;
        }

        System.out.println();
        System.out.println("[config] target=" + conf.targetHex());
        System.out.println("[config] charset=" + conf.charset + " length=" + conf.passwordLength
                + " keyspace=" + conf.totalSpace);
        System.out.println("[config] port=" + conf.serverPort
                + " chunkWindow=" + conf.chunkWindowSec + "s"
                + " leaseTimeout=" + conf.leaseTimeoutMs + "ms");

        CoordinatorState state = new CoordinatorState();
        WorkerRegistry registry = new WorkerRegistry();
        ChunkManager chunks = new ChunkManager(conf, registry, state);
        Broadcaster broadcaster = new Broadcaster(registry);
        ResultManager results = new ResultManager(conf, registry, chunks, state, broadcaster);
        NetworkServer server = new NetworkServer(conf.serverPort, conf, registry, chunks,
                results, state, broadcaster);
        HeartbeatMonitor monitor = new HeartbeatMonitor(chunks, registry);
        MonitorService monitorService = new MonitorService(registry, chunks, state, conf.targetHex());
        DashboardServer dashboardServer = new DashboardServer(monitorService);

        state.toRunning();
        monitor.start();
        monitorService.start();
        dashboardServer.start();

        final long[] finishedAt = new long[1];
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

        // Park the main thread until the state machine is terminal.
        while (!state.isTerminal()) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            printStatusLine(registry, chunks);
        }
        finishedAt[0] = System.currentTimeMillis();

        // Terminal: make sure nobody is still connected.
        if (state.current() == CoordinatorState.State.FINISHED_NOT_FOUND) {
            server.broadcastFinished(false);
        }

        if (state.current() == CoordinatorState.State.FINISHED_FOUND) {
            // Keep the process alive so the result stays visible in the web
            // dashboard (port 9001) at any time — a live worker connection
            // also keeps serving until it closes. Worker/monitor threads are
            // daemon and already idle here; Ctrl+C ends the process.
            final String found = state.foundCandidate();
            System.out.println();
            System.out.println("=== PASSWORD FOUND: " + found
                    + " (by " + state.foundByWorker() + ") ===");
            System.out.println("Dashboard remains available at http://<host>:9001/");
            System.out.println("Press Ctrl+C to exit.");
            Runtime.getRuntime().addShutdownHook(new Thread(() ->
                    System.out.println("[shutdown] exiting (dashboard closed)")));
            try {
                Thread.sleep(Long.MAX_VALUE); // park forever; Ctrl+C (shutdown hook) ends it
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            // Interrupted (Ctrl+C or exit) — fall through to shut down.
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
