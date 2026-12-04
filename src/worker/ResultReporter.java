package worker;

import common.Message;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Reports a successful password match to the Coordinator.
 *
 * Exactly ONE FOUND message leaves a Worker per run: a reported
 * AtomicBoolean guards the enqueue, so even if several hashing threads
 * appear to "find" a candidate at the same instant, only the first
 * one ever reaches the wire.
 */
public final class ResultReporter {

    private final String workerId;
    private final NetworkClient client;
    private final AtomicBoolean reported = new AtomicBoolean(false);

    public ResultReporter(String workerId, NetworkClient client) {
        this.workerId = workerId;
        this.client = client;
    }

    /**
     * Try to report a found candidate (tied to the chunk it was found in).
     *
     * @return true if this call sent (or queued) the FOUND message.
     */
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
