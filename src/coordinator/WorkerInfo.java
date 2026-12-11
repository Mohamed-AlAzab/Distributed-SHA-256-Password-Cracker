package coordinator;

/** Everything the coordinator knows about one worker.
 *  Every field is written by a single thread; volatile is enough. */
public final class WorkerInfo {
    public final String workerId;
    public final String hostname;
    public final String ip;
    public final int cores;

    public volatile long lastHeartbeatMs = System.currentTimeMillis();
    public volatile long currentChunkId = -1;
    public volatile long chunkLeaseDeadlineMs = 0;
    public volatile long measuredRate = 0;   // hashes/sec, 0 until measured
    public volatile long hashesDoneTotal = 0;

    /** Outbound queue for this connection; only the sender thread writes it. */
    public volatile java.util.concurrent.BlockingQueue<common.Message> outbox;

    /** The live socket, so a dead worker can be closed from outside. */
    public volatile java.net.Socket socket;

    public WorkerInfo(String workerId, String hostname, String ip, int cores) {
        this.workerId = workerId;
        this.hostname = hostname;
        this.ip = ip;
        this.cores = cores;
    }

    @Override
    public String toString() {
        return workerId + "(" + hostname + "@" + ip + ", cores=" + cores
                + ", rate=" + measuredRate + ")";
    }
}
