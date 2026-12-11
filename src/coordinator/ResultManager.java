package coordinator;

import java.security.MessageDigest;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import common.Constants;
import common.Keyspace;
import common.Message;

/**
 * Checks every FOUND message: is the worker known, is the candidate well
 * formed, does its hash match, does it fall inside a chunk the worker
 * owns? If all four pass, this worker wins the run: ABORT goes to everyone,
 * then FINISHED, and the state ends as FINISHED_FOUND.
 */
public final class ResultManager {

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

    public ResultManager(WorkerRegistry registry, ChunkManager chunks,
                         CoordinatorState state, Broadcaster broadcaster) {
        this.registry = registry;
        this.chunks = chunks;
        this.state = state;
        this.broadcaster = broadcaster;
    }

    /** Called by ConnectionHandler on every FOUND message. */
    public void onFound(String workerId, long chunkId, String candidate) {
        System.out.println("[result] FOUND from " + workerId + " chunk#" + chunkId
                + " candidate=" + candidate);

        // 1. Do we know this worker?
        if (registry.get(workerId) == null) {
            System.out.println("[result] rejected: worker not registered");
            return;
        }
        // 2. Right length, and only charset characters?
        if (!Keyspace.isValidCandidate(candidate, Constants.CHARSET, Constants.PASSWORD_LENGTH)) {
            System.out.println("[result] rejected: candidate outside charset/length");
            return;
        }
        // 3. Does its hash match the target?
        byte[] actual;
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            actual = md.digest(candidate.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new RuntimeException(e); // SHA-256 is guaranteed present
        }
        if (!MessageDigest.isEqual(actual, Constants.TARGET_BYTES)) {
            System.out.println("[result] rejected: SHA-256 mismatch");
            return;
        }
        // 4. Is it inside a chunk this worker actually owns?
        long globalIndex;
        try {
            globalIndex = Keyspace.stringToIndex(candidate, Constants.CHARSET, Constants.PASSWORD_LENGTH);
        } catch (IllegalArgumentException e) {
            System.out.println("[result] rejected: cannot map candidate to index: " + e);
            return;
        }
        if (!chunks.validateFound(workerId, chunkId, globalIndex)) {
            System.out.println("[result] rejected: chunk not assigned to worker or index outside range");
            return;
        }
        // Every check passed — claim the win (only the first one can).
        if (!state.claimFound(candidate, workerId)) {
            chunks.noteFoundResolved(chunkId);
            System.out.println("[result] rejected: another result was already decided");
            return;
        }
        chunks.noteFoundResolved(chunkId);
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

        // After a brief gap so workers observe the ABORT, send the terminal
        // FINISHED on the same connections.
        stopTimer.schedule(() -> {
            broadcaster.broadcast(Message.finished(true));
            state.toFinishedFound();
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("[stop] FINISHED_FOUND broadcast in %.0f ms%n", ms);
        }, Constants.ABORT_TO_FINISHED_MS, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        stopTimer.shutdownNow();
    }
}
