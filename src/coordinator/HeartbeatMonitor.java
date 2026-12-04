package coordinator;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * A single scheduled tick (~1 s) that:
 *  1. marks workers whose heartbeat is overdue as dead (disconnect path:
 *     socket closed, registry entry removed, in-flight chunk handed back),
 *  2. asks ChunkManager to expire overdue chunk leases.
 *
 * It never mutates chunk state itself — it only triggers ChunkManager, so
 * there is exactly one code path that changes chunk ownership.
 */
public final class HeartbeatMonitor {

    static final long HEARTBEAT_INTERVAL_MS = 1_000;
    /** A worker is dead after this many missed heartbeats. */
    static final long HEARTBEAT_GRACE_MS = 10_000;

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "heartbeat-monitor");
        t.setDaemon(true);
        return t;
    });

    private final ChunkManager chunks;
    private final WorkerRegistry registry;
    private volatile boolean running = true;

    public HeartbeatMonitor(ChunkManager chunks, WorkerRegistry registry) {
        this.chunks = chunks;
        this.registry = registry;
    }

    public void start() {
        timer.scheduleAtFixedRate(this::tick, HEARTBEAT_INTERVAL_MS,
                HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
        System.out.println("[monitor] heartbeat monitor started (tick=" + HEARTBEAT_INTERVAL_MS + " ms)");
    }

    private void tick() {
        if (!running) return;
        try {
            long now = System.currentTimeMillis();

            // 1. Detect workers that stopped sending heartbeats. Closing the
            //    socket makes the connection's receiver/sender threads notice
            //    and run the shared exactly-once cleanup (registry remove +
            //    in-flight chunk handed back to ChunkManager).
            for (String s : registry.ids()) {
                WorkerInfo info = registry.get(s);
                if (info == null) continue;
                if (now - info.lastHeartbeatMs > HEARTBEAT_GRACE_MS) {
                    System.out.println("[monitor] " + s + " missed heartbeats, closing socket");
                    try {
                        if (info.socket != null) info.socket.close();
                    } catch (java.io.IOException ignored) {
                    }
                }
            }

            // 2. Expire overdue chunk leases (also covers chunks of live workers
            //    whose sender/receiver threads are wedged).
            int n = chunks.expireOverdueLeases();
            if (n > 0) System.out.println("[monitor] expired " + n + " lease(s)");
        } catch (Throwable t) {
            System.err.println("[monitor] tick failed: " + t);
        }
    }

    public void stop() {
        running = false;
        timer.shutdownNow();
    }
}
