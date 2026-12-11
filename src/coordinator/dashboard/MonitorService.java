package coordinator.dashboard;

import coordinator.ChunkManager;
import coordinator.CoordinatorState;
import coordinator.WorkerInfo;
import coordinator.WorkerRegistry;

import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Ticks once a second and reads the coordinator's state (registry, chunks,
 * run state) to build the snapshot the dashboard shows: worker health,
 * hashrates, progress, and who disconnected recently. It only reads —
 * never changes the core state. Keeps 5 minutes of hashrate history for
 * the charts.
 */
public final class MonitorService {

    public static final long PUBLISH_INTERVAL_MS = 1_000;
    /** Heartbeat older than this => shown as "unhealthy" (the core closes at 10 s). */
    public static final long UNHEALTHY_AFTER_MS = 5_000;
    static final int HISTORY_SECONDS = 300;
    static final int DISCONNECT_LOG_SIZE = 20;

    /** One hashrate sample for a point in time. */
    public record Sample(long t, long v) {}

    /** What we know about one worker; kept briefly after it leaves. */
    public static final class WRecord {
        public String id;
        public String hostname;
        public String ip;
        public int cores;
        public long lastHeartbeatMs;
        public long measuredRate;
        public ArrayDeque<Sample> rateHistory = new ArrayDeque<>();
    }

    /** A worker we no longer have — for the disconnect log. */
    public static final class Disconnected {
        public String id;
        public String hostname;
        public String ip;
        public int cores;
        public long lastRate;
        public long disconnectMs;
        public String reason = "disconnected";
    }

    private final WorkerRegistry registry;
    private final ChunkManager chunks;
    private final CoordinatorState state;
    /** The target digest, shown so the browser can verify the found password. */
    private final String targetHex;

    private final Map<String, WRecord> records = new ConcurrentHashMap<>();
    private final List<Disconnected> disconnected = new ArrayList<>(); // head = newest, size <= 20
    private final ArrayDeque<Sample> aggregateHistory = new ArrayDeque<>();
    private int totalEverConnected = 0;

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "dashboard-monitor");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean running = true;

    public MonitorService(WorkerRegistry registry, ChunkManager chunks,
                          CoordinatorState state, String targetHex) {
        this.registry = registry;
        this.chunks = chunks;
        this.state = state;
        this.targetHex = targetHex;
    }

    public void start() {
        timer.scheduleAtFixedRate(this::tick, PUBLISH_INTERVAL_MS, PUBLISH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        running = false;
        timer.shutdownNow();
    }

    private void tick() {
        if (!running) return;
        try {
            long now = System.currentTimeMillis();

            // Refresh each worker's record; pick up newcomers.
            for (WorkerInfo info : registry.all()) {
                WRecord r = records.computeIfAbsent(info.workerId, id -> {
                    totalEverConnected++;
                    return newRecord(info);
                });
                r.hostname = info.hostname;
                r.ip = info.ip;
                r.cores = info.cores;
                r.lastHeartbeatMs = info.lastHeartbeatMs;
                r.measuredRate = info.measuredRate;
            }

            // Anyone gone from the registry since last tick left — log them.
            synchronized (records) {
                for (String id : new ArrayList<>(records.keySet())) {
                    if (registry.get(id) == null) {
                        WRecord r = records.remove(id);
                        if (r != null) recordDisconnect(r, now);
                    }
                }

                // One hashrate sample per tick, for the charts.
                long aggregate = 0;
                for (WRecord r : records.values()) {
                    pushSample(r.rateHistory, now, r.measuredRate);
                    aggregate += r.measuredRate;
                }
                pushSample(aggregateHistory, now, aggregate);
            }
        } catch (Throwable t) {
            System.err.println("[dashboard] monitor tick failed: " + t);
        }
    }

    private static WRecord newRecord(WorkerInfo info) {
        WRecord r = new WRecord();
        r.id = info.workerId;
        r.hostname = info.hostname;
        r.ip = info.ip;
        r.cores = info.cores;
        r.lastHeartbeatMs = info.lastHeartbeatMs;
        r.measuredRate = info.measuredRate;
        return r;
    }

    private static void pushSample(ArrayDeque<Sample> ring, long t, long v) {
        ring.addLast(new Sample(t, v));
        while (ring.size() > HISTORY_SECONDS + 10) ring.removeFirst();
    }

    private void recordDisconnect(WRecord r, long at) {
        synchronized (disconnected) {
            Disconnected d = new Disconnected();
            d.id = r.id;
            d.hostname = r.hostname;
            d.ip = r.ip;
            d.cores = r.cores;
            d.lastRate = r.measuredRate;
            d.disconnectMs = at;
            disconnected.add(0, d);
            while (disconnected.size() > DISCONNECT_LOG_SIZE) disconnected.remove(disconnected.size() - 1);
        }
        System.out.println("[dashboard] worker disconnected: " + r.id + " (" + r.hostname + "@" + r.ip + ")");
    }

    /** Builds the JSON snapshot the dashboard clients show. */
    public String snapshot() {
        long now = System.currentTimeMillis();
        long aggregateHs = 0;
        long totalCores = 0;
        int unhealthy = 0;

        // The workers list; rateHistory is a flat [t, v, t, v, ...] array.
        Json workers = Json.begin().beginArray();
        synchronized (records) {
            List<WRecord> list = new ArrayList<>(records.values());
            list.sort((a, b) -> a.id.compareTo(b.id));
            for (WRecord r : list) {
                boolean healthy = (now - r.lastHeartbeatMs) <= UNHEALTHY_AFTER_MS;
                if (!healthy) unhealthy++;
                // Unresponsive workers count as 0 in the aggregate.
                aggregateHs += healthy ? r.measuredRate : 0;
                totalCores += r.cores;
                workers.beginObject()
                        .str("id", r.id)
                        .str("hostname", r.hostname)
                        .str("ip", r.ip)
                        .str("deviceType", r.id)
                        .num("cores", r.cores)
                        .num("hashrate", healthy ? r.measuredRate : 0)
                        .str("status", "online")
                        .str("health", healthy ? "healthy" : "unhealthy")
                        .num("lastHeartbeatMs", r.lastHeartbeatMs)
                        .num("currentChunkId", currentChunk(r.id))
                        .num("hashesDoneTotal", hashesDone(r.id))
                        .member("rateHistory").beginArray();
                for (Sample s : r.rateHistory) workers.elNum(s.t).elNum(s.v);
                workers.end();
                workers.end();
            }
        }
        workers.end();

        // Recently disconnected workers, newest first.
        Json dis = Json.begin().beginArray();
        synchronized (disconnected) {
            for (Disconnected d : disconnected) {
                dis.beginObject()
                        .str("id", d.id)
                        .str("hostname", d.hostname)
                        .str("ip", d.ip)
                        .num("cores", d.cores)
                        .num("lastRate", d.lastRate)
                        .num("disconnectMs", d.disconnectMs)
                        .str("reason", d.reason)
                        .end();
            }
        }
        dis.end();

        // The total hashrate over time, [t, v, t, v, ...].
        Json aggHist = Json.begin().beginArray();
        synchronized (records) {
            for (Sample s : aggregateHistory) aggHist.elNum(s.t).elNum(s.v);
        }
        aggHist.end();

        long completedSpace = chunks.completedSpace();
        long totalSpace = chunks.totalSpace();
        String found = state.foundCandidate();

        return Json.begin().beginObject()
                .num("serverTime", now)
                .str("state", state.current().name())
                .str("foundCandidate", found)
                .str("targetDigest", targetHex)
                .num("totalSpace", totalSpace)
                .num("completedSpace", completedSpace)
                .num("progress", totalSpace > 0 ? 100.0 * completedSpace / totalSpace : 0.0)
                .member("aggregates").beginObject()
                        .num("workerCount", registry.size())
                        .num("everConnected", totalEverConnected)
                        .num("totalCores", totalCores)
                        .num("hashrate", aggregateHs)
                        .num("unhealthyCount", unhealthy)
                        .end()
                .member("workers").raw(workers.toString())
                .member("aggregateHistory").raw(aggHist.toString())
                .member("disconnected").raw(dis.toString())
                .end()
                .toString();
    }

    private long currentChunk(String id) {
        WorkerInfo i = registry.get(id);
        return i != null ? i.currentChunkId : -1;
    }

    private long hashesDone(String id) {
        WorkerInfo i = registry.get(id);
        return i != null ? i.hashesDoneTotal : 0;
    }

}
