package coordinator;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import common.Constants;

/**
 * Ticks every second: closes workers that went quiet and expires
 * chunk leases that are overdue.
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

            // Close anyone who went quiet.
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

            // Expire chunks whose lease is up.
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
