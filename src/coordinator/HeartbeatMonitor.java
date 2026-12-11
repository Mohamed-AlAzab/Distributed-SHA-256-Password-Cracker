package coordinator;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import common.Constants;

/**
 * Ticks once a second and closes the sockets of workers that stopped
 * heartbeating, then asks ChunkManager to expire overdue chunk leases.
 */
public final class HeartbeatMonitor {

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
        timer.scheduleAtFixedRate(this::tick, Constants.MONITOR_TICK_MS,
                Constants.MONITOR_TICK_MS, TimeUnit.MILLISECONDS);
        System.out.println("[monitor] heartbeat monitor started (tick=" + Constants.MONITOR_TICK_MS + " ms)");
    }

    private void tick() {
        if (!running) return;
        try {
            long now = System.currentTimeMillis();

            // Close anyone who went quiet; the connection's own cleanup
            // then takes care of the registry and the in-flight chunk.
            for (String s : registry.ids()) {
                WorkerInfo info = registry.get(s);
                if (info == null) continue;
                if (now - info.lastHeartbeatMs > Constants.HEARTBEAT_GRACE_MS) {
                    System.out.println("[monitor] " + s + " missed heartbeats, closing socket");
                    try {
                        if (info.socket != null) info.socket.close();
                    } catch (java.io.IOException ignored) {
                    }
                }
            }

            // Also expire chunks whose lease time is up.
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
