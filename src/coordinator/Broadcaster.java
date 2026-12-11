package coordinator;

import common.Message;

/**
 * Sends one message to every connected worker. It just puts the message in
 * each worker's outbox; the worker's own sender thread does the actual
 * writing. Used for the ABORT and the final FINISHED.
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
