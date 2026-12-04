package coordinator;

import java.util.concurrent.atomic.AtomicReference;

/**
 * The Coordinator state machine:
 *
 *   INITIALIZING → RUNNING → { FOUND_PENDING_BROADCAST → FINISHED_FOUND
 *                            | FINISHED_NOT_FOUND }
 *
 * Transitions are guarded by compare-and-set so a racing FOUND and a racing
 * FINISHED check can never both "win". The accepted FOUND candidate is kept
 * here so the ABORT broadcast and final log always use the verified value.
 */
public final class CoordinatorState {

    public enum State {
        INITIALIZING,
        RUNNING,
        FOUND_PENDING_BROADCAST,
        /** Terminal: valid password found (ABORT broadcast complete). */
        FINISHED_FOUND,
        /** Terminal: entire keyspace exhausted, no match. */
        FINISHED_NOT_FOUND
    }

    private final AtomicReference<State> state = new AtomicReference<>(State.INITIALIZING);
    /** The validated candidate; non-null only in the FOUND path. */
    private volatile String foundCandidate;
    private volatile String foundByWorker;

    public State current() {
        return state.get();
    }

    public boolean isRunning() {
        return state.get() == State.RUNNING;
    }

    public boolean isTerminal() {
        State s = state.get();
        return s == State.FINISHED_FOUND || s == State.FINISHED_NOT_FOUND;
    }

    public String foundCandidate() {
        return foundCandidate;
    }

    public String foundByWorker() {
        return foundByWorker;
    }

    public void toRunning() {
        state.compareAndSet(State.INITIALIZING, State.RUNNING);
    }

    /**
     * Try to claim the FOUND transition.
     * @return true if this caller won the race and owns the stop process.
     */
    public boolean claimFound(String candidate, String foundBy) {
        if (!state.compareAndSet(State.RUNNING, State.FOUND_PENDING_BROADCAST)) {
            return false;
        }
        this.foundCandidate = candidate;
        this.foundByWorker = foundBy;
        return true;
    }

    public void toFinishedFound() {
        state.compareAndSet(State.FOUND_PENDING_BROADCAST, State.FINISHED_FOUND);
    }

    /**
     * Try to claim the clean-exhaustion transition.
     * @return true if this caller won the race (no FOUND was ever accepted).
     */
    public boolean claimFinishedNotFound() {
        if (!state.compareAndSet(State.RUNNING, State.FINISHED_NOT_FOUND)) {
            return false;
        }
        // A FOUND that arrived between the RUNNING check and this point still
        // counts: roll back so it takes the FOUND path instead.
        if (foundCandidate != null) {
            state.compareAndSet(State.FINISHED_NOT_FOUND, State.FOUND_PENDING_BROADCAST);
            return false;
        }
        return true;
    }
}
