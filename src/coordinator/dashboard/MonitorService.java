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
 * The Coordinator's authoritative monitoring source for the dashboard.
 *
 * Runs a 1-second tick that READS the existing core state (WorkerRegistry,
 * ChunkManager, CoordinatorState) and derives everything the UI shows:
 *
 *  - per-worker health from lastHeartbeatMs (same 1 s heartbeat cadence the
 *    core protocol already enforces),
 *  - per-worker + aggregate hashrate from each worker's own measuredRate
 *    (reported over HEARTBEAT / CHUNK_REQUEST — never fabricated),
 *  - keyspace progress from the UNION (sweep) of ChunkManager's completed
 *    ranges, so a range completed twice (original + reassignment retry) is
 *    counted exactly once,
 *  - a recent-disconnected list, detected by diffing the registry each tick
 *    (the core registry removes dead workers, so we keep our own copy of
 *    their last known data — zero changes to the core classes).
 *
 * Rate history: one sample per second, kept for 300 s (5 min) aggregate and
 * per worker, for the UI charts.
 */
public final class MonitorService {

    public static final long PUBLISH_INTERVAL_MS = 1_000;
    /** Heartbeat older than this => worker shown as "unhealthy" (core force-closes at 10 s). */
    public static final long UNHEALTHY_AFTER_MS = 5_000;
    static final int HISTORY_SECONDS = 300;
    static final int DISCONNECT_LOG_SIZE = 20;

    /** {t, v} sample used by both ring buffers. */
    public record Sample(long t, long v) {}

    /** Last known data for a worker (kept after removal for the disconnect log). */
    public static final class WRecord {
        public String id;
        public String hostname;
        public String ip;
        public int cores;
        public long lastHeartbeatMs;
        public long measuredRate;
        public ArrayDeque<Sample> rateHistory = new ArrayDeque<>();
    }

    /** A worker that left the registry (seen on tick N, gone on tick N+1). */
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
    /** The SHA-256 target digest (hex) — shown on the dashboard so the found
     *  password can be verified in the browser (sha256(found) == target). */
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

    // ------------------------------------------------------------------
    // Tick: sample, detect joins/leaves
    // ------------------------------------------------------------------

    private void tick() {
        if (!running) return;
        try {
            long now = System.currentTimeMillis();

            // Refresh per-worker records; record new joins.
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

            // Detect leaves (forced close / BYE / crash).
            synchronized (records) {
                for (String id : new ArrayList<>(records.keySet())) {
                    if (registry.get(id) == null) {
                        WRecord r = records.remove(id);
                        if (r != null) recordDisconnect(r, now);
                    }
                }

                // Rate history: one sample per tick, capped at HISTORY_SECONDS.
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

    // ------------------------------------------------------------------
    // Snapshot (JSON) — the single source of truth served to UI clients
    // ------------------------------------------------------------------

    /** Builds a fresh immutable JSON snapshot. Called by the HTTP/WS server. */
    public String snapshot() {
        long now = System.currentTimeMillis();
        long aggregateHs = 0;
        long totalCores = 0;
        int unhealthy = 0;

        // workers[] — element objects, flat rateHistory as [t, v, t, v, ...]
        Json workers = Json.begin().beginArray();
        synchronized (records) {
            List<WRecord> list = new ArrayList<>(records.values());
            list.sort((a, b) -> a.id.compareTo(b.id));
            for (WRecord r : list) {
                boolean healthy = (now - r.lastHeartbeatMs) <= UNHEALTHY_AFTER_MS;
                if (!healthy) unhealthy++;
                aggregateHs += healthy ? r.measuredRate : 0;  // unresponsive workers contribute nothing
                totalCores += r.cores;
                workers.beginObject()
                        .str("id", r.id)
                        .str("hostname", r.hostname)
                        .str("ip", r.ip)
                        .str("deviceType", r.id)
                        .num("cores", r.cores)
                        .num("hashrate", healthy ? r.measuredRate : 0)
                        .str("status", "online")              // in-registry == online
                        .str("health", healthy ? "healthy" : "unhealthy")
                        .num("lastHeartbeatMs", r.lastHeartbeatMs)
                        .num("currentChunkId", currentChunk(r.id))
                        .num("hashesDoneTotal", hashesDone(r.id))
                        .member("rateHistory").beginArray();
                for (Sample s : r.rateHistory) workers.elNum(s.t).elNum(s.v);
                workers.end(); // rateHistory
                workers.end(); // worker object
            }
        }
        workers.end(); // workers array

        // disconnected[] — most recent first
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

        // aggregateHistory — [t, v, t, v, ...]
        Json aggHist = Json.begin().beginArray();
        synchronized (records) {
            for (Sample s : aggregateHistory) aggHist.elNum(s.t).elNum(s.v);
        }
        aggHist.end();

        long completedSpace = unionCompletedSpace();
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

    /**
     * Exact completed candidates = size of the UNION of all COMPLETED chunk
     * ranges (read from ChunkManager's immutable snapshot — zero core changes):
     * sweep ascending, merge overlaps. A range finished twice (original +
     * reassignment retry) therefore counts exactly once — no double-counted
     * progress, per Bonus A.
     */
    public long unionCompletedSpace() {
        long total = 0;
        long curStart = -1, curEnd = -1;
        List<long[]> ranges = new ArrayList<>();
        for (ChunkManager.ChunkRecord r : chunks.snapshotChunks().values()) {
            if (r.status == ChunkManager.ChunkStatus.COMPLETED && r.start < r.end) {
                ranges.add(new long[]{r.start, r.end});
            }
        }
        ranges.sort((a, b) -> Long.compare(a[0], b[0]));
        for (long[] rg : ranges) {
            long s = rg[0], en = rg[1];
            if (curStart < 0) { curStart = s; curEnd = en; }
            else if (s <= curEnd) { curEnd = Math.max(curEnd, en); }
            else { total += curEnd - curStart; curStart = s; curEnd = en; }
        }
        if (curStart >= 0) total += curEnd - curStart;
        return total;
    }
}
