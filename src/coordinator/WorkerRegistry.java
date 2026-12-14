package coordinator;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * All currently connected workers, keyed by id.
 *
 * Ids are sticky per device: a device is identified by the IP it connects
 * from, and the number assigned to that IP is remembered forever. If the
 * same device reconnects (even after a crash), it gets back the id it had
 * before — worker-1 stays worker-1. A new device always gets a new number.
 */
public final class WorkerRegistry {

    private final Map<String, WorkerInfo> workers = new ConcurrentHashMap<>();
    private final Map<String, Slot> slots = new ConcurrentHashMap<>();
    private final AtomicLong idCounter = new AtomicLong(0);

    /** The id assigned to one device (source IP), kept for its whole lifetime. */
    private static final class Slot {
        final String workerId;
        volatile WorkerInfo current;   // the live registration, or null

        Slot(String workerId) {
            this.workerId = workerId;
        }
    }

    /** Adds a worker and returns its id (fresh if new device, sticky if returning). */
    public String register(String hostname, String ip, int cores) {
        boolean returning = slots.containsKey(ip);
        Slot slot = slots.computeIfAbsent(ip,
                ignored -> new Slot("worker-" + idCounter.incrementAndGet()));
        WorkerInfo info = new WorkerInfo(slot.workerId, hostname, ip, cores);
        slot.current = info;
        workers.put(info.workerId, info);
        System.out.println("[registry] registered " + info
                + (returning ? " (reconnected, id kept)" : ""));
        return slot.workerId;
    }

    public WorkerInfo get(String workerId) {
        return workers.get(workerId);
    }

    /**
     * Remove a worker — but only if the live registration for that id is the
     * one we pass in. When a device reconnects, its new WorkerInfo replaces
     * the old one; a stale dying connection must not delete the fresh one.
     */
    public void remove(String workerId, WorkerInfo expected) {
        boolean[] removed = {false};
        workers.computeIfPresent(workerId, (id, live) -> {
            if (live == expected) {
                removed[0] = true;
                return null; // delete the entry
            }
            return live; // someone else owns this id now
        });
        if (removed[0]) {
            System.out.println("[registry] removed " + expected);
        }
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
