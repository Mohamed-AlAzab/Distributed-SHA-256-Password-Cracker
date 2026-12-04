package coordinator;

import common.Configuration;

import java.security.MessageDigest;
import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import common.Keyspace;
import common.Message;

/**
 * Validates every FOUND message and accepts the first valid one.
 *
 * Validation (in order of cheapness):
 *   1. worker is registered and connected,
 *   2. candidate has the configured length and only charset characters,
 *   3. SHA-256(candidate) == target  (MessageDigest.isEqual),
 *   4. under ChunkManager's lock: the reported chunk exists, is currently
 *      ASSIGNED to that worker, and the candidate's global index falls
 *      inside the chunk's [start, end).
 *
 * Only after all four, the Coordinator claims the FOUND transition via a
 * compare-and-set on CoordinatorState — an invalid FOUND is simply rejected
 * and the search continues; a valid one triggers the global stop:
 *
 *   ABORT -> every connected worker (over their existing sender queues)
 *   FINISHED(found=true) -> after a short grace so workers observe the ABORT
 *   state -> FINISHED_FOUND
 *
 * The stop path runs on its own daemon thread so the receiver thread that
 * delivered the FOUND is never blocked mid-read.
 */
public final class ResultManager {

    private final Configuration conf;
    private final WorkerRegistry registry;
    private final ChunkManager chunks;
    private final CoordinatorState state;
    private final Broadcaster broadcaster;
    private final ScheduledExecutorService stopTimer =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "stop-broadcast");
                t.setDaemon(true);
                return t;
            });

    public ResultManager(Configuration conf, WorkerRegistry registry, ChunkManager chunks,
                          CoordinatorState state, Broadcaster broadcaster) {
        this.conf = conf;
        this.registry = registry;
        this.chunks = chunks;
        this.state = state;
        this.broadcaster = broadcaster;
    }

    /** Called by ConnectionHandler on every FOUND message. */
    public void onFound(String workerId, long chunkId, String candidate) {
        System.out.println("[result] FOUND from " + workerId + " chunk#" + chunkId
                + " candidate=" + candidate);

        // --- 1. Registration -------------------------------------------------
        if (registry.get(workerId) == null) {
            System.out.println("[result] rejected: worker not registered");
            return;
        }
        // --- 2. Candidate format ---------------------------------------------
        if (!Keyspace.isValidCandidate(candidate, conf.charset, conf.passwordLength)) {
            System.out.println("[result] rejected: candidate outside charset/length");
            return;
        }
        // --- 3. Hash match -----------------------------------------------------
        byte[] actual;
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            actual = md.digest(candidate.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new RuntimeException(e); // SHA-256 is guaranteed present
        }
        if (!MessageDigest.isEqual(actual, conf.targetBytes)) {
            System.out.println("[result] rejected: SHA-256 mismatch");
            return;
        }
        // --- 4. Chunk ownership + range membership, under the shared lock -----
        long globalIndex;
        try {
            globalIndex = Keyspace.stringToIndex(candidate, conf.charset, conf.passwordLength);
        } catch (IllegalArgumentException e) {
            System.out.println("[result] rejected: cannot map candidate to index: " + e);
            return;
        }
        if (!chunks.validateFound(workerId, chunkId, globalIndex)) {
            System.out.println("[result] rejected: chunk not assigned to worker or index outside range");
            return;
        }
        // --- Claim: only the first valid result wins --------------------------
        if (!state.claimFound(candidate, workerId)) {
            System.out.println("[result] rejected: another result was already decided");
            return;
        }
        System.out.println("[result] ACCEPTED candidate=" + candidate + " by " + workerId);
        startGlobalStop();
    }

    /** The global stop process: ABORT to everyone, then FINISHED. */
    private void startGlobalStop() {
        String candidate = state.foundCandidate();
        String foundBy = state.foundByWorker();
        long t0 = System.nanoTime();

        // ABORT via each connection's existing queue -> dedicated sender thread
        // writes it immediately; no new connections, no polling delay.
        broadcaster.broadcast(Message.abort(candidate, foundBy));
        System.out.println("[stop] ABORT broadcast to " + registry.size() + " worker(s)");

        // Give workers one scheduling interval to observe the ABORT and stop
        // their pool, then send the terminal FINISHED on the same connections.
        stopTimer.schedule(() -> {
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            broadcaster.broadcast(Message.finished(true));
            state.toFinishedFound();
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("[stop] FINISHED_FOUND broadcast in %.0f ms (budget 1000 ms)%n", ms);
        }, 0, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        stopTimer.shutdownNow();
    }
}
