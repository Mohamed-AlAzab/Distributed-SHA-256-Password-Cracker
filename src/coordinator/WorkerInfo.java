package coordinator;

/**
 * Mutable per-worker bookkeeping kept in the WorkerRegistry.
 *
 * Fields are written by at most one thread per field:
 *   lastHeartbeatMs / hashesDone — connection receiver thread
 *   currentChunk  / chunkLeaseDeadline — ChunkManager (under its lock)
 *   measuredRate  — connection receiver thread (CHUNK_REQUEST / HEARTBEAT)
 *   outbox        — set once at registration, read by sender/broadcast
 * All reads happen on other threads; volatile is enough for visibility and
 * none of these fields needs to be atomic together.
 */
public final class WorkerInfo {
    public final String workerId;
    public final String hostname;
    public final String ip;
    public final int cores;

    public volatile long lastHeartbeatMs = System.currentTimeMillis();
    public volatile long currentChunkId = -1;
    public volatile long chunkLeaseDeadlineMs = 0;
    public volatile long measuredRate = 0;          // hashes/sec, 0 = not yet measured
    public volatile long hashesDoneTotal = 0;       // lifetime hashes reported
    public volatile int registeredCores;

    /** Per-connection outbound queue; the connection is the only writer. */
    public volatile java.util.concurrent.BlockingQueue<common.Message> outbox;

    /** The live socket, so the monitor/shutdown can close a dead worker. */
    public volatile java.net.Socket socket;

    public WorkerInfo(String workerId, String hostname, String ip, int cores) {
        this.workerId = workerId;
        this.hostname = hostname;
        this.ip = ip;
        this.cores = cores;
        this.registeredCores = cores;
    }

    @Override
    public String toString() {
        return workerId + "(" + hostname + "@" + ip + ", cores=" + cores
                + ", rate=" + measuredRate + ")";
    }
}
