package coordinator;

/** What the coordinator knows about one worker. */
public final class WorkerInfo {
    public final String workerId;
    public final String hostname;
    public final String ip;
    public final int cores;

    public volatile long lastHeartbeatMs = System.currentTimeMillis();
    public volatile long currentChunkId = -1;
    public volatile long chunkLeaseDeadlineMs = 0;
    public volatile long measuredRate = 0;   // hashes/sec
    public volatile long hashesDoneTotal = 0;

    /** The outbound message queue for this connection. */
    public volatile java.util.concurrent.BlockingQueue<common.Message> outbox;

    /** The socket, so we can close the worker from outside. */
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
