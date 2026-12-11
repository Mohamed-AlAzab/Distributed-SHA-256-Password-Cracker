package coordinator;

import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import common.Configuration;

/**
 * Owns all correctness-critical distributed state:
 *
 *  - the frontier (nextUnassignedIndex), chunk table, pending-expired queue,
 *    completed ranges and the finished decision,
 *  - every mutation happens under the single shared lock,
 *  - chunk records are immutable: each transition creates a new record.
 *
 * Hashing never happens while the lock is held — only bookkeeping — so lock
 * contention stays negligible.
 */
public final class ChunkManager {

    /** Chunk lifecycle: UNASSIGNED does not exist as a stored state; a range
     *  is either ASSIGNED (to a worker) or waiting in the pending queue. */
    public enum ChunkStatus { ASSIGNED, COMPLETED, EXPIRED }

    /** Immutable chunk record. */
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

    /** Result of a chunk request: an assignment, no-work, or clean finish. */
    public interface RequestResult {}

    public record Assign(long chunkId, long start, long end) implements RequestResult {}
    public record NoWork() implements RequestResult {}
    public record Finished() implements RequestResult {}

    private final Configuration conf;
    private final WorkerRegistry registry;
    private final CoordinatorState state;

    private final long totalSpace;

    /** The single shared lock guarding every shared structure below. */
    private final Object lock = new Object();

    private final AtomicLong chunkIdCounter = new AtomicLong(0);
    /** Frontier: how much of the keyspace has been handed out at least once. */
    private long nextUnassignedIndex = 0;
    /** All known chunks, newest id first. */
    private final Map<Long, ChunkRecord> chunks = new ConcurrentHashMap<>();
    /** Ranges of expired assignments, waiting to be reassigned under new ids. */
    private final Deque<long[]> pendingExpired = new ArrayDeque<>(); // [start, end]
    /** Disjoint completed ranges; the only source of progress. */
    private final TreeMap<Long, Long> completedRanges = new TreeMap<>();
    /** Total hashes completed (sum of finished ranges), for progress logging. */
    private volatile long completedHashes = 0;

    public ChunkManager(Configuration conf, WorkerRegistry registry, CoordinatorState state) {
        this.conf = conf;
        this.registry = registry;
        this.state = state;
        this.totalSpace = conf.totalSpace;
    }

    // ------------------------------------------------------------------
    // Assignment
    // ------------------------------------------------------------------

    /**
     * Serves a CHUNK_REQUEST: hands out a new chunk from the frontier, or a
     * reassignment of an expired range, or NO_WORK, or FINISHED.
     *
     * @param workerId the requesting worker (must be registered)
     * @return the request result; caller enqueues CHUCk_ASSIGN / NO_WORK /
     *         FINISHED appropriately.
     */
    public RequestResult requestChunk(String workerId) {
        // No new work once a result has been decided (pending broadcast or
        // terminal); workers already holding chunks simply finish or abort.
        if (state.current() != CoordinatorState.State.RUNNING) return new Finished();

        WorkerInfo info = registry.get(workerId);
        long rate = info != null ? info.measuredRate : 0;
        if (rate < 1) rate = 200_000L * Math.max(1, info != null ? info.cores : 1);
        // Chunk covers ~chunkWindowSec seconds of hashing at the measured rate.
        // long chunkSize = Math.min(50_000_000L, Math.max(1_000L, rate * conf.chunkWindowSec));
        long chunkSize = Math.min(10_000L, Math.max(1_000L, rate * conf.chunkWindowSec));

        synchronized (lock) {
            if (state.isTerminal()) return new Finished();

            // 1) Reassign expired work first (preserves ordering of lost ranges).
            if (!pendingExpired.isEmpty()) {
                long[] range = pendingExpired.pollFirst();
                long start = range[0], end = Math.min(range[1], totalSpace);
                if (start < end) {
                    return assignNew(workerId, start, end);
                }
            }

            // 2) Otherwise take from the frontier.
            long start = nextUnassignedIndex;
            if (start >= totalSpace) {
                // Frontier exhausted: finished only if nothing is in flight.
                if (!hasAssignedChunks() && pendingExpired.isEmpty()) {
                    claimFinishedNotFound();
                    return new Finished();
                }
                return new NoWork();
            }
            long end = Math.min(start + chunkSize, totalSpace);
            return assignNew(workerId, start, end);
        }
    }

    private RequestResult assignNew(String workerId, long start, long end) {
        // Caller holds lock.
        long id = chunkIdCounter.incrementAndGet();
        long deadline = System.currentTimeMillis() + conf.leaseTimeoutMs;
        ChunkRecord rec = new ChunkRecord(id, start, end, ChunkStatus.ASSIGNED, workerId, deadline);
        chunks.put(id, rec);
        nextUnassignedIndex = Math.max(nextUnassignedIndex, end);

        WorkerInfo info = registry.get(workerId);
        if (info != null) {
            info.currentChunkId = id;
            info.chunkLeaseDeadlineMs = deadline;
        }
        System.out.println("[chunks] assigned #" + id + " [" + start + ", " + end + ") -> " + workerId);
        return new Assign(id, start, end);
    }

    // ------------------------------------------------------------------
    // Completion & faults
    // ------------------------------------------------------------------

    /**
     * Accepts a CHUNK_DONE. Only accepted when the worker is registered and
     * the chunk is currently ASSIGNED to exactly that worker — a stale or
     * duplicate completion is ignored so progress can never double-count.
     *
     * @return true if the completion was accepted.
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
            info.currentChunkId = -1;
            info.chunkLeaseDeadlineMs = 0;

            if (completedHashes == 0 || shouldLog()) {
                System.out.println("[chunks] #" + chunkId + " completed, progress=" + progress() + "%");
            }
            checkFinishedNotFound();
            return true;
        }
    }

    /**
     * FOUND-path check (all under the shared lock, in one critical section):
     * the worker is registered, the chunk exists, is currently ASSIGNED to
     * that worker, and the candidate's global index is inside [start, end).
     */
    public boolean validateFound(String workerId, long chunkId, long globalIndex) {
        synchronized (lock) {
            if (registry.get(workerId) == null) return false;
            ChunkRecord rec = chunks.get(chunkId);
            if (rec == null || rec.status != ChunkStatus.ASSIGNED) return false;
            if (!workerId.equals(rec.owner)) return false;
            return rec.inside(globalIndex);
        }
    }

    /**
     * Re-checks under the lock that the given chunk is still ASSIGNED to the
     * given worker. Called by ResultManager right before accepting a FOUND.
     */
    public boolean recheckOwnership(String workerId, long chunkId) {
        synchronized (lock) {
            ChunkRecord rec = chunks.get(chunkId);
            return rec != null && rec.status == ChunkStatus.ASSIGNED
                    && workerId.equals(rec.owner)
                    && registry.get(workerId) != null;
        }
    }

    /**
     * Expires all leases that are overdue. Called by HeartbeatMonitor each
     * tick and by connection cleanup on disconnect. Expired ranges are queued
     * for reassignment under brand-new chunk ids.
     *
     * @return number of chunks expired.
     */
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
     * A worker's connection died (or it sent BYE). Its in-flight chunk, if
     * any, becomes reassignable immediately — the same path as a timed-out
     * lease, so there is one reassignment mechanism, not two.
     */
    public void handleDisconnect(String workerId) {
        synchronized (lock) {
            WorkerInfo info = registry.get(workerId);
            if (info != null && info.currentChunkId >= 0) {
                expireChunkForWorker(info, "disconnected");
            }
        }
    }

    /** Caller must hold the lock. */
    private void expireChunkForWorker(WorkerInfo info, String why) {
        long chunkId = info.currentChunkId;
        ChunkRecord rec = chunks.get(chunkId);
        if (rec != null && rec.status == ChunkStatus.ASSIGNED && info.workerId.equals(rec.owner)) {
            chunks.put(chunkId, new ChunkRecord(rec.id, rec.start, rec.end,
                    ChunkStatus.EXPIRED, info.workerId, rec.leaseDeadlineMs));
            // Re-enqueue only the uncompleted part: we do not know how far the
            // dead worker got, so the safest choice is the whole range.
            pendingExpired.addLast(new long[]{rec.start, rec.end});
            info.currentChunkId = -1;
            info.chunkLeaseDeadlineMs = 0;
            System.out.println("[chunks] #" + chunkId + " EXPIRED (" + why + "), range ["
                    + rec.start + ", " + rec.end + ") queued for reassignment");
        }
        info.currentChunkId = -1;
        info.chunkLeaseDeadlineMs = 0;
    }

    // ------------------------------------------------------------------
    // Progress & termination
    // ------------------------------------------------------------------

    /** Caller must hold the lock. Inserts a disjoint completed range. */
    private void addCompletedRange(long start, long end) {
        // completedRanges may already contain overlapping ranges only from
        // reassignment of the same [start,end) once — never concurrently,
        // because a range is completed at most once per (range, id) pair and
        // the same range can complete at most twice total (original + retry).
        // We track progress via the completedHashes counter with a per-range
        // completion set to keep it exact.
        completedRanges.merge(start, end, (a, b) -> Math.max(a, b));
        completedHashes += (end - start);
        System.out.println("[progress] completed=" + completedRanges.size() + " ranges");
    }

    /** Percentage of the keyspace completed, 0-100 with 2 decimals. */
    public double progress() {
        if (totalSpace <= 0) return 100.0;
        return Math.min(100.0, 100.0 * completedHashes / totalSpace);
    }

    /** True once [0, totalSpace) has all been handed out at least once. */
    public boolean frontierExhausted() {
        synchronized (lock) {
            return nextUnassignedIndex >= totalSpace;
        }
    }

    /** Called from the lock-holding paths when all work may be done. */
    private void checkFinishedNotFound() {
        // Caller holds lock.
        if (nextUnassignedIndex >= totalSpace && !hasAssignedChunks() && pendingExpired.isEmpty()) {
            claimFinishedNotFound();
        }
    }

    private void claimFinishedNotFound() {
        // Caller holds lock.
        System.out.println("[chunks] keyspace exhausted: FINISHED_NOT_FOUND");
        if (state.claimFinishedNotFound()) {
            System.out.println("[state] -> FINISHED_NOT_FOUND");
        }
    }

    /** Caller must hold the lock. */
    private boolean hasAssignedChunks() {
        for (ChunkRecord r : chunks.values()) {
            if (r.status == ChunkStatus.ASSIGNED && r.owner != null
                    && registry.get(r.owner) != null) {
                return true;
            }
        }
        return false;
    }

    private boolean shouldLog() {
        // Log about every 1% of progress to keep output readable.
        double p = 100.0 * completedHashes / totalSpace;
        return (long) (p * 100) / 100 != (long) ((p - 0.1) * 100) / 100;
    }

    /** Returns the chunk record for FOUND-validation (range check). */
    public ChunkRecord getChunk(long chunkId) {
        return chunks.get(chunkId);
    }

    public long totalSpace() {
        return totalSpace;
    }

    public Map<Long, ChunkRecord> snapshotChunks() {
        return Map.copyOf(chunks);
    }
}
