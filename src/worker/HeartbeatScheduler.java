package worker;

import common.Message;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Sends a HEARTBEAT to the Coordinator about every second on its OWN
 * single-thread ScheduledExecutorService — fully independent of the hashing
 * pool, so heartbeats keep arriving even while all cores are busy hashing
 * (implPlan: "this is what lets heartbeats survive 100% CPU usage").
 */
public final class HeartbeatScheduler {

    public static final long INTERVAL_MS = 1_000;

    /** A heartbeat carries the worker's current measured rate. */
    private final LongSupplier rateSupplier;
    private final LongSupplier hashesSupplier;
    private final java.util.function.Supplier<Long> currentChunkSupplier;
    private final String workerId;
    private final NetworkClient client;

    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "worker-heartbeat");
                t.setDaemon(true);
                return t;
            });
    private ScheduledFuture<?> future;

    public HeartbeatScheduler(String workerId,
                              NetworkClient client,
                              LongSupplier rateSupplier,
                              LongSupplier hashesSupplier,
                              java.util.function.Supplier<Long> currentChunkSupplier) {
        this.workerId = workerId;
        this.client = client;
        this.rateSupplier = rateSupplier;
        this.hashesSupplier = hashesSupplier;
        this.currentChunkSupplier = currentChunkSupplier;
    }

    public void start() {
        future = timer.scheduleAtFixedRate(this::tick, INTERVAL_MS, INTERVAL_MS,
                TimeUnit.MILLISECONDS);
        System.out.println("[heartbeat] scheduler started (interval=" + INTERVAL_MS + " ms)");
    }

    private void tick() {
        if (client.isClosed()) return;
        try {
            long chunkId = currentChunkSupplier.get();
            long hashes = hashesSupplier.getAsLong();
            long rate = rateSupplier.getAsLong();
            client.send(Message.heartbeat(workerId, chunkId, hashes, rate));
        } catch (Throwable t) {
            System.err.println("[heartbeat] tick failed: " + t);
        }
    }

    public void stop() {
        if (future != null) future.cancel(false);
        timer.shutdownNow();
    }
}
