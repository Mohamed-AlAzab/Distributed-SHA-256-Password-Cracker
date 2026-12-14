package coordinator;

import java.util.concurrent.atomic.AtomicReference;

/**
 * The run's phases:
 *
 *   INITIALIZING → RUNNING → { FOUND_PENDING_BROADCAST → FINISHED_FOUND
 *                            | FINISHED_NOT_FOUND }
 *
 * Every jump is a compare-and-set, so "found" and "finished, not found"
 * can never both win.
 */
public final class CoordinatorState {

    public enum State {
        INITIALIZING,
        RUNNING,
        FOUND_PENDING_BROADCAST,
        /** Password found; the run is over. */
        FINISHED_FOUND,
        /** Keyspace exhausted; no match. */
        FINISHED_NOT_FOUND
    }

    private final AtomicReference<State> state = new AtomicReference<>(State.INITIALIZING);
    /** The candidate we accepted, if any. */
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

    /** Claim the win; only the first caller gets true. */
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

    /** Claim the clean finish; mutually exclusive with claimFound(). */
    public boolean claimFinishedNotFound() {
        return state.compareAndSet(State.RUNNING, State.FINISHED_NOT_FOUND);
    }
}
