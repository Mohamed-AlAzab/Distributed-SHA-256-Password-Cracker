package coordinator;

import common.Message;

/**
 * Fans a message out to every currently connected worker through each of
 * their per-connection outbound queues. Enqueueing is instant and each
 * connection's dedicated sender thread writes it to the socket, so an ABORT
 * reaches every live worker as soon as its queue is serviced — no new
 * connections, no polling, which is what keeps the cluster-wide stop under
 * the 1-second budget.
 */
public final class Broadcaster {

    private final WorkerRegistry registry;

    public Broadcaster(WorkerRegistry registry) {
        this.registry = registry;
    }

    public void broadcast(Message msg) {
        for (WorkerInfo info : registry.all()) {
            if (info.outbox != null) info.outbox.offer(msg);
        }
    }
}
