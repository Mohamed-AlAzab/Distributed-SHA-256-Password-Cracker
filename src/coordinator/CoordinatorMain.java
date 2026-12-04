package coordinator;

import common.Configuration;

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
 *
 * Runs until the state machine reaches FINISHED_FOUND or FINISHED_NOT_FOUND,
 * then closes the accept loop. Worker connections are daemon threads and die
 * with the JVM.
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

        state.toRunning();
        monitor.start();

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

        // Terminal: make sure nobody is still connected, then shut down.
        if (state.current() == CoordinatorState.State.FINISHED_NOT_FOUND) {
            server.broadcastFinished(false);
        }
        shutdownQuietly(server, monitor, results, registry, state, chunks);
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
                                        CoordinatorState state, ChunkManager chunks) {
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
