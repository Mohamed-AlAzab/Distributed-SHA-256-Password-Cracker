package coordinator;

import common.Message;

/** Send one message to every connected worker. */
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
