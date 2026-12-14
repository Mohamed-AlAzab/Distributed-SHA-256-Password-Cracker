package coordinator;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import common.Constants;

/**
 * Tracks all chunks: who holds what, and how much is done.
 * One lock protects everything; hashing never happens under it.
 */
public final class ChunkManager {

    public enum ChunkStatus { ASSIGNED, COMPLETED, EXPIRED }

    /** One chunk: a range of the keyspace and who currently holds it. */
    public static final class ChunkRecord {
        public final long id;
        public final long start;      // inclusive global index
        public final long end;        // exclusive global index
        public final ChunkStatus status;
        public final String owner;    // null when unowned
        public final long leaseDeadlineMs;

        ChunkRecord(long id, long start, long end, ChunkStatus status,
                    String owner, long leaseDeadlineMs) {
            this.id = id;
            this.start = start;
            this.end = end;
            this.status = status;
            this.owner = owner;
            this.leaseDeadlineMs = leaseDeadlineMs;
        }

        public boolean inside(long globalIndex) {
            return globalIndex >= start && globalIndex < end;
        }
    }

    /** What a CHUNK_REQUEST gets back. */
    public interface RequestResult {}

    public record Assign(long chunkId, long start, long end) implements RequestResult {}
    public record NoWork() implements RequestResult {}
    public record Finished() implements RequestResult {}

    private final WorkerRegistry registry;
    private final CoordinatorState state;

    private final long totalSpace;

    private final Object lock = new Object();

    private final AtomicLong chunkIdCounter = new AtomicLong(0);
    /** How far new ground has been handed out. */
    private long nextUnassignedIndex = 0;
    private final Map<Long, ChunkRecord> chunks = new ConcurrentHashMap<>();
    /** Expired ranges, waiting to go out again under new ids. */
    private final Deque<long[]> pendingExpired = new ArrayDeque<>(); // [start, end]
    /** Completed ranges, merged so they never overlap. */
    private final TreeMap<Long, Long> completedRanges = new TreeMap<>();
    private int assignedChunks = 0;
    /** Chunks with a FOUND being checked; they hold back the finished check. */
    private final java.util.HashSet<Long> inFlightFounds = new java.util.HashSet<>();

    public ChunkManager(WorkerRegistry registry, CoordinatorState state) {
        this.registry = registry;
        this.state = state;
        this.totalSpace = Constants.TOTAL_SPACE;
    }

    /** Answer a CHUNK_REQUEST: a chunk, NO_WORK, or FINISHED. */
    public RequestResult requestChunk(String workerId) {
        if (state.current() != CoordinatorState.State.RUNNING) return new Finished();

        WorkerInfo info = registry.get(workerId);
        long rate = info != null ? info.measuredRate : 0;
        if (rate < 1) rate = 200_000L * Math.max(1, info != null ? info.cores : 1); // guess until measured
        // Mobile workers pause when backgrounded; give them a smaller chunk.
        boolean mobile = info != null && isMobile(info.hostname);
        int window = mobile ? Constants.CHUNK_WINDOW_SEC_MOBILE : Constants.CHUNK_WINDOW_SEC;
        long max = mobile ? Constants.CHUNK_SIZE_MAX_MOBILE : Constants.CHUNK_SIZE_MAX;
        // Size the chunk to ~`window` seconds of hashing.
        long chunkSize = Math.min(max, Math.max(Constants.CHUNK_SIZE_MIN, rate * window));

        synchronized (lock) {
            if (state.isTerminal()) return new Finished();

            // Expired ranges go back out first, then new ground.
            if (!pendingExpired.isEmpty()) {
                long[] range = pendingExpired.pollFirst();
                long start = range[0], end = Math.min(range[1], totalSpace);
                if (start < end) {
                    return assignNew(workerId, start, end);
                }
            }

            long start = nextUnassignedIndex;
            if (start >= totalSpace) {
                // Nothing new left. Finished means: nothing in flight,
                // nothing waiting, and every index hashed.
                if (assignedChunks == 0 && pendingExpired.isEmpty()
                        && inFlightFounds.isEmpty() && isAllCompleted()) {
                    claimFinishedNotFound();
                    return new Finished();
                }
                return new NoWork();
            }
            long end = Math.min(start + chunkSize, totalSpace);
            return assignNew(workerId, start, end);
        }
    }

    /** Phones advertise a recognizable hostname (iPhone, iPad, Android, Samsung, …). */
    private static boolean isMobile(String hostname) {
        if (hostname == null) return false;
        String h = hostname.toLowerCase();
        return h.contains("iphone") || h.contains("ipad") || h.contains("android")
                || h.contains("samsung") || h.contains("pixel") || h.contains("mobile");
    }

    private RequestResult assignNew(String workerId, long start, long end) {
        long id = chunkIdCounter.incrementAndGet();
        long deadline = System.currentTimeMillis() + Constants.LEASE_TIMEOUT_MS;
        ChunkRecord rec = new ChunkRecord(id, start, end, ChunkStatus.ASSIGNED, workerId, deadline);
        chunks.put(id, rec);
        nextUnassignedIndex = Math.max(nextUnassignedIndex, end);
        assignedChunks++;

        WorkerInfo info = registry.get(workerId);
        if (info != null) {
            info.currentChunkId = id;
            info.chunkLeaseDeadlineMs = deadline;
        }
        System.out.println("[chunks] assigned #" + id + " [" + start + ", " + end + ") -> " + workerId);
        return new Assign(id, start, end);
    }

    /**
     * Accept a CHUNK_DONE, only if that worker still owns the chunk.
     * Stale or duplicate completions are ignored.
     */
    public boolean markDone(String workerId, long chunkId) {
        synchronized (lock) {
            ChunkRecord rec = chunks.get(chunkId);
            WorkerInfo info = registry.get(workerId);
            if (info == null || rec == null
                    || rec.status != ChunkStatus.ASSIGNED
                    || !workerId.equals(rec.owner)) {
                return false; // stale, duplicate, or unknown
            }
            chunks.put(chunkId, new ChunkRecord(rec.id, rec.start, rec.end,
                    ChunkStatus.COMPLETED, workerId, rec.leaseDeadlineMs));
            addCompletedRange(rec.start, rec.end);
            assignedChunks--;
            info.currentChunkId = -1;
            info.chunkLeaseDeadlineMs = 0;

            System.out.println("[chunks] #" + chunkId + " completed (" + info.workerId + "), progress=" + progress() + "%");
            checkFinishedNotFound();
            return true;
        }
    }

    /**
     * True if the worker owns a chunk that contains this candidate.
     * Marks the chunk in-flight until the result is settled.
     */
    public boolean validateFound(String workerId, long chunkId, long globalIndex) {
        synchronized (lock) {
            if (registry.get(workerId) == null) return false;
            ChunkRecord rec = chunks.get(chunkId);
            if (rec == null || rec.status != ChunkStatus.ASSIGNED) return false;
            if (!workerId.equals(rec.owner)) return false;
            if (!rec.inside(globalIndex)) return false;
            inFlightFounds.add(chunkId);
            return true;
        }
    }

    /** A FOUND has been dealt with; unblocks the finished check. */
    public void noteFoundResolved(long chunkId) {
        synchronized (lock) {
            if (inFlightFounds.remove(chunkId)) {
                claimFinishedNotFoundIfReady();
            }
        }
    }

    private void claimFinishedNotFoundIfReady() {
        if (nextUnassignedIndex >= totalSpace && assignedChunks == 0
                && pendingExpired.isEmpty() && inFlightFounds.isEmpty()
                && isAllCompleted()) {
            claimFinishedNotFound();
        }
    }

    /** Expire chunks past their lease and queue their ranges again. */
    public int expireOverdueLeases() {
        long now = System.currentTimeMillis();
        int n = 0;
        synchronized (lock) {
            for (String id : registry.ids()) {
                WorkerInfo info = registry.get(id);
                if (info == null || info.currentChunkId < 0) continue;
                if (now >= info.chunkLeaseDeadlineMs) {
                    expireChunkForWorker(info, "lease-expired");
                    n++;
                }
            }
        }
        return n;
    }

    /**
     * A worker dropped off: its chunk, if any, goes back to the queue.
     * The info must be the one that owns this connection, so a stale dying
     * connection can't expire the chunk of a reconnected registration.
     */
    public void handleDisconnect(String workerId, WorkerInfo info) {
        synchronized (lock) {
            if (info != null && info.currentChunkId >= 0) {
                expireChunkForWorker(info, "disconnected");
            }
        }
    }

    private void expireChunkForWorker(WorkerInfo info, String why) {
        long chunkId = info.currentChunkId;
        ChunkRecord rec = chunks.get(chunkId);
        if (rec != null && rec.status == ChunkStatus.ASSIGNED && info.workerId.equals(rec.owner)) {
            chunks.put(chunkId, new ChunkRecord(rec.id, rec.start, rec.end,
                    ChunkStatus.EXPIRED, info.workerId, rec.leaseDeadlineMs));
            assignedChunks--;
            // We don't know how far it got, so the whole range goes back out;
            // re-hashing some of it is harmless.
            pendingExpired.addLast(new long[]{rec.start, rec.end});
            System.out.println("[chunks] #" + chunkId + " EXPIRED (" + why + "), range ["
                    + rec.start + ", " + rec.end + ") queued for reassignment");
        }
        info.currentChunkId = -1;
        info.chunkLeaseDeadlineMs = 0;
    }

    /** Add a finished range, merging it with its neighbours. */
    private void addCompletedRange(long start, long end) {
        var it = completedRanges.headMap(end, true).lastEntry();
        if (it != null && it.getKey() <= end) {
            start = Math.min(start, it.getKey());
            end = Math.max(end, it.getValue());
            completedRanges.remove(it.getKey());
        }
        while (true) {
            var next = completedRanges.higherKey(start);
            if (next != null && next <= end) {
                end = Math.max(end, completedRanges.remove(next));
            } else {
                break;
            }
        }
        completedRanges.put(start, end);
    }

    /** Percentage of the keyspace that is done. */
    public double progress() {
        long completed;
        synchronized (lock) {
            completed = unionSize();
        }
        if (totalSpace <= 0) return 100.0;
        return Math.min(100.0, 100.0 * completed / totalSpace);
    }

    /** How many candidates are done. */
    public long completedSpace() {
        synchronized (lock) {
            return unionSize();
        }
    }

    private long unionSize() {
        long total = 0;
        for (var e : completedRanges.entrySet()) total += e.getValue() - e.getKey();
        return total;
    }

    /** True when every index has been handed out at least once. */
    public boolean frontierExhausted() {
        synchronized (lock) {
            return nextUnassignedIndex >= totalSpace;
        }
    }

    private void checkFinishedNotFound() {
        claimFinishedNotFoundIfReady();
    }

    private boolean isAllCompleted() {
        return unionSize() >= totalSpace;
    }

    private void claimFinishedNotFound() {
        System.out.println("[chunks] keyspace exhausted: FINISHED_NOT_FOUND");
        if (state.claimFinishedNotFound()) {
            System.out.println("[state] -> FINISHED_NOT_FOUND");
        }
    }

    public ChunkRecord getChunk(long chunkId) {
        return chunks.get(chunkId);
    }

    public long totalSpace() {
        return totalSpace;
    }
}
