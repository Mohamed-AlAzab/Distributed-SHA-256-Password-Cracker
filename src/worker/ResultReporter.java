package worker;

import common.Message;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Sends the FOUND message to the coordinator. A flag keeps at most one
 * FOUND per run — even if several threads "find" it in the same instant,
 * only the first one reaches the wire.
 */
public final class ResultReporter {

    private final String workerId;
    private final NetworkClient client;
    private final AtomicBoolean reported = new AtomicBoolean(false);

    public ResultReporter(String workerId, NetworkClient client) {
        this.workerId = workerId;
        this.client = client;
    }

    /** Sends the FOUND if this is the first one. */
    public boolean report(long chunkId, String candidate) {
        if (!reported.compareAndSet(false, true)) return false;
        client.send(Message.found(workerId, chunkId, candidate));
        System.out.println("[report] FOUND queued: candidate=" + candidate
                + " chunk#" + chunkId + " by " + workerId);
        return true;
    }

    public boolean isReported() {
        return reported.get();
    }
}
