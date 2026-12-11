package coordinator;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** All currently connected workers, keyed by id. */
public final class WorkerRegistry {

    private final Map<String, WorkerInfo> workers = new ConcurrentHashMap<>();
    private final AtomicLong idCounter = new AtomicLong(0);

    /** Adds a worker and returns its fresh id. */
    public String register(String hostname, String ip, int cores) {
        String id = "worker-" + idCounter.incrementAndGet();
        WorkerInfo info = new WorkerInfo(id, hostname, ip, cores);
        workers.put(id, info);
        System.out.println("[registry] registered " + info);
        return id;
    }

    public WorkerInfo get(String workerId) {
        return workers.get(workerId);
    }

    /** Removes a worker; the connection cleanup guarantees this runs once. */
    public void remove(String workerId) {
        WorkerInfo removed = workers.remove(workerId);
        if (removed != null) System.out.println("[registry] removed " + removed);
    }

    public int size() {
        return workers.size();
    }

    public Set<String> ids() {
        return workers.keySet();
    }

    public java.util.Collection<WorkerInfo> all() {
        return workers.values();
    }
}
