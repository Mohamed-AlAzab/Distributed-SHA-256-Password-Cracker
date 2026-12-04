# Distributed SHA-256 Password Cracker — Implementation Plan

## 1. Architecture Overview

The system is a **Coordinator** process and one or more **Worker** processes, each running on a distinct physical machine on the same LAN/Wi-Fi. The Coordinator owns the full keyspace [0, N^L) for a password of length L over a charset of size N, splits it into chunks, and hands chunks to Workers on request (pull/lease model). Each Worker runs a local thread pool sized to its CPU core count and hashes candidates in parallel. Workers send periodic heartbeats so the Coordinator can detect crashes or disconnects and reassign unfinished work. The instant one Worker finds the password, the Coordinator verifies it and broadcasts a stop signal so every Worker halts within one second. A read-only monitoring page can optionally sit on top of the Coordinator's state, entirely separate from the core logic.

This architecture is kept deliberately plain: plain TCP sockets, a small JDK-only binary protocol, ExecutorService for local parallelism, and a single shared lock for the few operations that must be atomic across the cluster (assigning a chunk, completing it, reassigning it, and deciding the search is finished). No message broker, database, RPC framework, or web socket layer is introduced, since none of those is required to meet the project's requirements and each would add a failure surface without adding correctness.

## 2. Main Components and Responsibilities

### Coordinator process

| Component        | Responsibility                                                                                                                                                                                                                                           |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| NetworkServer    | Accepts TCP connections; starts one sender and one receiver thread per Worker connection.                                                                                                                                                                |
| WorkerRegistry   | ConcurrentHashMap\<WorkerId, WorkerInfo> holding hostname, IP, core count, last-seen time, current chunk, measured hashing rate — needed for both fault detection and the dashboard/report.                                                              |
| ChunkManager     | Assigns new chunks, reassigns expired ones, tracks chunk state and completed ranges, and decides whether the keyspace is exhausted. This is the one place where correctness-critical shared state lives, so it is also the only place that needs a lock. |
| HeartbeatMonitor | A single ScheduledExecutorService tick (\~1s) that asks ChunkManager to expire overdue leases. It never mutates chunk state itself — it only triggers ChunkManager, so there is exactly one code path that changes chunk ownership.                      |
| ResultManager    | Validates every FOUND message (registration, candidate format, SHA-256 match, chunk ownership, range membership) and accepts the first valid one via AtomicBoolean resultDecided.                                                                        |
| CoordinatorState | The small state machine \`INITIALIZING → RUNNING → {FOUND_PENDING_BROADCAST → FINISHED_FOUND                                                                                                                                                             |

### Worker process

| Component           | Responsibility                                                                                                                                                                                                                                       |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| NetworkClient       | One receiver thread handling ABORT, CHUNK_ASSIGN, NO_WORK, FINISHED; one sender thread draining an outbound queue. It never hashes.                                                                                                                  |
| HeartbeatScheduler  | Its own single-thread ScheduledExecutorService, sending a heartbeat every \~1s regardless of what the hashing threads are doing — this is what lets heartbeats survive 100% CPU usage.                                                               |
| LocalExecutor       | Executors.newFixedThreadPool(availableProcessors()); splits an assigned chunk into N contiguous sub-ranges, one HashTask per sub-range.                                                                                                              |
| HashTask            | Computes candidates and digests for one sub-range. **Each HashTask creates and keeps its own MessageDigest instance** — this is mandatory because MessageDigest is not thread-safe, and the project spec calls this out explicitly as Requirement 1. |
| CancellationManager | Holds the shared AtomicBoolean cancelled and AtomicReference\<String> result that every HashTask polls every 1,000–10,000 iterations.                                                                                                                |
| ResultReporter      | Sends at most one FOUND message per Worker run, guarded by its own AtomicBoolean report.                                                                                                                                                             |

### Common package

Protocol (framing/serialization), MessageType (enum), Keyspace (index↔string conversion, odometer increment, validation), Configuration (CLI parsing and defaults). These stay as plain utility classes — there is no need for interfaces or factories around them, since each has exactly one implementation and one caller context.

### Optional dashboard (separate from the core system)

A small com.sun.net.httpserver.HttpServer exposing one read-only GET /api/status endpoint plus a static HTML page that polls it every second. It reads WorkerRegistry and ChunkManager state and never writes to it, and it is not required for the coordinator/worker protocol to function. It is built last, only after the core system passes its tests, so that it never risks the correctness-critical path.

## 3. Communication Protocol

The protocol is a small, length-prefixed binary format over plain TCP, built only with DataInputStream/DataOutputStream — JSON or a third-party serialization library is unnecessary overhead here and the project explicitly asks for a JDK-only build.

**Framing:** [4-byte length][1-byte MessageType][fields]. The sender serializes into a ByteArrayOutputStream, writes the type and fields through a DataOutputStream, then writes the length followed by the payload, flushing once. The receiver reads the 4-byte length, calls readFully() for the exact number of bytes, then parses the type and fields from a DataInputStream wrapped around that buffer. The receiver rejects an implausible length before allocating a buffer for it, and rejects unknown message types or malformed bodies instead of crashing the connection thread. Strings use writeUTF()/readUTF().

**Message catalogue:**

| Direction            | Message       | Fields                              | Purpose                      |
| -------------------- | ------------- | ----------------------------------- | ---------------------------- |
| Worker → Coordinator | REGISTER      | hostname, cores                     | Register a device            |
| Coordinator → Worker | REGISTER_ACK  | workerId, target, charset, length   | Confirm registration         |
| Worker → Coordinator | CHUNK_REQUEST | workerId, measuredRate              | Request work                 |
| Coordinator → Worker | CHUNK_ASSIGN  | chunkId, start, end                 | Assign a chunk               |
| Coordinator → Worker | NO_WORK       | —                                   | No work right now, try again |
| Worker → Coordinator | HEARTBEAT     | workerId, chunkId, hashesDone, rate | Progress + liveness          |
| Worker → Coordinator | CHUNK_DONE    | workerId, chunkId                   | Chunk completed              |
| Worker → Coordinator | FOUND         | workerId, chunkId, candidate        | Report a match               |
| Coordinator → Worker | ABORT         | candidate, foundBy                  | Stop everyone                |
| Coordinator → Worker | FINISHED      | found                               | Terminal state               |
| Worker → Coordinator | BYE           | workerId                            | Graceful disconnect          |

All keyspace indexes and counters (start, end, hashesDone, rate) are long, since the keyspace can exceed int range well before it exceeds long range.

**One writer per socket.** Each TCP connection owns one outbound BlockingQueue\<Message>, one sender thread draining it, and one receiver thread. Every component enqueues outgoing messages instead of writing to the socket directly, which is what guarantees only one thread ever writes to a given connection — this is the simplest way to avoid interleaved/corrupted writes without a lock around the socket itself.

**Disconnect handling.** Both sender and receiver threads can discover a dead connection. A shared AtomicBoolean closed ensures cleanup runs exactly once: whichever thread wins closed.compareAndSet(false, true) closes the socket, removes the Worker from the registry, and hands its in-flight chunk to ChunkManager so the HeartbeatMonitor path reassigns it — the same path used for a timed-out lease, so there is one reassignment mechanism, not two.

## 4. Chunk Distribution and Fault Tolerance

**Keyspace.** The search space is the integer interval [0, N^L), computed with Math.multiplyExact() so a configuration whose space does not fit in a long throws ArithmeticException and is rejected before the Coordinator opens any socket. This directly satisfies the PDF's framing of the space as [0, N^L − 1] and the project's correctness tests for configuration validation.

**Chunk sizing.** On a Worker's first request, an estimated rate (200_000 \* cores) is used; afterwards the Worker's own measured rate drives:

chunkSize = clamp(measuredRate \* chunkWindowSec, 1_000, 50_000_000);

This keeps chunks large enough that network round-trips don't dominate, and small enough that one slow device does not hold a disproportionate share of the keyspace — directly addressing the straggler trade-off the report must discuss.

**Chunk lifecycle:** UNASSIGNED → ASSIGNED → COMPLETED, or ASSIGNED → EXPIRED_REASSIGNABLE → ASSIGNED (new chunk id, same [start, end) range) when a lease expires or a Worker disconnects. A ChunkRecord is treated as immutable — every transition creates a new record — which removes a whole class of accidental-mutation bugs without needing extra machinery.

**One shared lock, few responsibilities.** ChunkManager holds a single synchronized block (or ReentrantLock) guarding: nextUnassignedIndex, chunk-table transitions, the pending expired-chunk queue, completedRanges, and the finished/not-finished decision. All of these must be serialized because any one of them can race with any other (two Workers requesting a chunk at once, a lease expiring while a CHUNK_DONE arrives, a FINISHED check racing an assignment). Hashing never happens while the lock is held — only bookkeeping does — so lock contention stays negligible.

**Progress vs. frontier.** nextUnassignedIndex only tracks how much of the keyspace has been handed out at least once; it is not progress. Actual progress comes from a TreeMap\<Long, Long> of disjoint completedRanges, updated only when a CHUNK_DONE is accepted:

Progress = \frac{\text{Total completed hashes}}{totalSpace} \times 100

A CHUNK_DONE is accepted only if the Worker is registered, the chunk exists, is currently ASSIGNED, and is assigned to that Worker — a stale or duplicate completion (e.g., from a Worker whose chunk was already reassigned) is simply ignored, so progress can never be double-counted.

**Reassignment on failure.** When a lease expires (or a socket closes), the Coordinator re-checks the chunk's current state and owner under the lock, moves it to EXPIRED_REASSIGNABLE, and queues its original range for reassignment under a brand-new chunk id. Any later message that still names the old chunk id is rejected, which is what prevents a slow or zombie Worker from corrupting a range another Worker is now working on — this directly satisfies the PDF's fault-tolerance requirement (Requirement 2) and the force-kill/rejoin test in the test plan.

**NO_WORK vs. FINISHED.** NO_WORK means the frontier is exhausted but some chunk is still in flight — the Worker waits \~500 ms and asks again; it must not exit. FINISHED is sent only when nextUnassignedIndex >= totalSpace, no chunk is ASSIGNED, no expired chunk is pending, and no result has been found — checked under the same lock as everything else, so a FINISHED decision can never race an in-flight assignment or reassignment.

## 5. Local Parallel Hashing and Cancellation

**Thread pool.** LocalExecutor uses Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors()). On receiving a chunk, it splits [start, end) into N contiguous sub-ranges (one per thread), creates one shared cancellation flag and one shared result reference for the chunk, and submits one HashTask per sub-range, keeping the Futures so they can be cancelled.

**Thread-local MessageDigest — mandatory, not optional.** Each HashTask creates its own MessageDigest.getInstance("SHA-256") and never shares it with another thread. The PDF's Requirement 1 states this explicitly: MessageDigest is not thread-safe, so sharing one instance across threads would silently corrupt results. This is the single most important correctness rule in the local engine and must not be simplified away for convenience.

**Candidate generation.** The first index of a sub-range is converted to a candidate string once (mixed-radix, base-N, first charset character = digit 0). Every subsequent candidate in that sub-range is produced by incrementing the last character and carrying, which is O(1) amortized instead of re-deriving every index from scratch.

**Digest comparison.** The target hex digest is parsed into a byte[32] once at startup; every computed digest is compared with MessageDigest.isEqual(actualHash, targetHash) — constant-time and avoids re-encoding every candidate digest back to hex just to compare strings.

**Cancellation.** Every HashTask checks the shared AtomicBoolean cancelled flag (and Thread.currentThread().isInterrupted()) every \~1,000–10,000 iterations — this is the actual stop mechanism, because interrupting a tight CPU-bound hashing loop does not reliably stop it on its own. When a task finds a match it does result.compareAndSet(null, candidate); only the first winner succeeds, and it immediately sets the cancellation flag so sibling tasks exit at their next checkpoint. Future.cancel(true) is used to interrupt running tasks and skip any that have not started yet.

**Exactly one FOUND per Worker.** ResultReporter guards sending with its own AtomicBoolean reported, so even if two local threads both appear to “find” something at the same instant, only one FOUND message leaves the Worker.

**Global cancellation path (sub-1-second stop — Requirement 3).** On the Coordinator side, ResultManager validates every FOUND message before accepting it: the Worker must be registered and connected; the candidate's length and every character must match the configured length and charset; its SHA-256 digest must match the target; the reported chunk must exist, be ASSIGNED to that Worker, and the candidate's computed global index must fall inside that chunk's [start, end). Only after this check, re-verified under the shared lock (registration, chunk ownership, chunk state, and resultDecided all rechecked together), does the Coordinator do resultDecided.compareAndSet(false, true). An invalid FOUND is simply rejected and the search continues — it must never be able to stop the cluster. Once accepted: move state to FOUND_PENDING_BROADCAST, broadcast ABORT to every connected Worker over their existing sender queues (which is what keeps the stop latency low — no new connections, no polling delay), each Worker sets its cancellation flag, stops its LocalExecutor (shutdown() then a short timeout then shutdownNow() if needed), stops its HeartbeatScheduler, and sends BYE before closing its socket. Because the outbound queue is drained by a dedicated sender thread per connection, ABORT reaches every worker as soon as its queue is serviced, which in practice is well under the 1-second budget the PDF requires.

## 6. Implementation Plan by Week

The original 8-phase breakdown has been collapsed to match the PDF's own 4-week milestone schedule, so the plan can be checked against the syllabus directly.

### Week 1 — Local parallel engine

- Keyspace: charset/length validation, Math.multiplyExact() overflow checks, index↔string conversion, odometer increment, SHA-256 comparison.
- LocalExecutor, HashTask (own MessageDigest per task), CancellationManager.
- A runnable single-process brute-forcer and the single-thread vs. multi-thread benchmark (Section 7) on a fixed workload.
- **Acceptance:** aaaaa at index 0, 99999 at the final index for the default charset/length 5; empty/duplicate charsets rejected; zero/negative lengths rejected; an oversized search space produces a clean configuration error instead of a crash; both execution modes process the same number of hashes and agree on the result.

### Week 2 — Physical multi-device cluster

- Binary framing (Protocol, MessageType), NetworkServer, NetworkClient, per-connection outbound queue and sender/receiver threads.
- WorkerRegistry, ChunkManager with the shared lock, dynamic chunk assignment and the NO_WORK/FINISHED distinction, so a Worker joining mid-search or asking for a second chunk behaves correctly.
- ResultManager, FOUND validation, and the ABORT broadcast.
- **Acceptance:** two or more physical machines (no VMs/containers, per the PDF's hardware policy) exchange REGISTER/REGISTER_ACK and chunks correctly; concurrent CHUNK_REQUESTs never receive overlapping new ranges; a new Worker can join after the search has started and receive work without anyone restarting; a valid FOUND triggers ABORT and every Worker stops within one second.

### Week 3 — Fault tolerance and report

- HeartbeatScheduler (Worker) and HeartbeatMonitor (Coordinator) on independent ScheduledExecutorServices; lease expiry and reassignment through ChunkManager; rejection of stale messages tied to an old chunk id.
- Force-kill testing: kill a Worker mid-chunk, confirm its range is reassigned under a new chunk id and completed by a surviving Worker, with no double-counted progress.
- Draft the 2-page report (Section 7 below lists exactly what it needs).
- If time remains, build the optional dashboard (Section 2) — after the core system passes its tests, never before.
- **Acceptance:** heartbeats keep arriving while all cores are at 100%; a heartbeat and a lease-expiration check can never both mutate the same chunk; a disconnected Worker's chunk is reassigned and finished by someone else; the cluster still reaches FINISHED_NOT_FOUND correctly on a hash with no solution.

### Week 4 — Bugs, polish, and demo

- Full test-vector pass (Section 7), run the cluster stress test with real devices, fix anything the stress test surfaces, finalize CLI defaults and error messages, rehearse the live demo end-to-end (including the forced disconnect and the mid-run join, since both are graded live).

## 7. Testing, Benchmarking, and Report Requirements

### Correctness test vectors (from the PDF's standard test table, charset abcdefghijklmnopqrstuvwxyz0123456789, N=36)

| Test           | L | Expected                  | Purpose                                   |
| -------------- | - | ------------------------- | ----------------------------------------- |
| Lower bound    | 5 | aaaaa                     | Index 0 is not skipped                    |
| Medium run     | 5 | z9x2a                     | Mid-keyspace correctness, speedup & abort |
| Upper bound    | 5 | 99999                     | Final index N^L - 1 is reached            |
| Exhaustion     | 5 | NOT FOUND                 | Clean FINISHED_NOT_FOUND, no deadlock     |
| Cluster stress | 6 | (secret, from instructor) | Multi-device run with a forced crash      |

Also required: empty/duplicate charsets rejected, invalid (zero/negative) lengths rejected, an oversized search space rejected with a clear error, an invalid FOUND candidate rejected without affecting the search, and a candidate outside its reporting chunk's range rejected.

### Distributed-system tests

| Test                                 | Expected result                       |
| ------------------------------------ | ------------------------------------- |
| Multiple simultaneous CHUNK_REQUESTs | No overlapping new assignments        |
| Worker joins mid-search              | Receives work, no restart needed      |
| Worker crashes mid-chunk             | Its range is reassigned, no work lost |
| Stale CHUNK_DONE (old chunk id)      | Ignored                               |
| Heartbeat while all cores are busy   | Still arrives on schedule             |
| Heartbeat racing lease expiration    | Exactly one state transition happens  |
| Two simultaneous FOUND messages      | Exactly one accepted cluster-wide     |
| Invalid FOUND message                | Search continues unaffected           |
| Full keyspace exhausted, no match    | FINISHED_NOT_FOUND                    |

### Multi-threading benchmark (Requirement 1)

A single test password is not enough to measure real speedup, so the benchmark runs a fixed workload (e.g. 5,000,000 candidate hashes) end-to-end without stopping early on a match:

1. Run the workload on one thread; measure execution time.
2. Run the identical workload across all available cores; measure execution time.
3. Repeat each run several times and average.
4. Record the number of available CPU cores on the test machine.

HashRate = \frac{TotalHashes}{ExecutionTime}



Speedup = \frac{AverageSingleThreadTime}{AverageMultiThreadTime}

| Measurement   | Single thread | Multiple threads |
| ------------- | ------------- | ---------------- |
| Total hashes  | 5,000,000     | 5,000,000        |
| Average time  | measured      | measured         |
| Hashes/second | calculated    | calculated       |
| Speedup       | 1x            | calculated       |

### Cluster stress test

A real multi-device run at password length 6, with at least one forced Worker disconnection mid-search and at least one Worker joining after the search has already started, ending in a correct result with no lost or duplicated work — this is exactly the live evaluation scenario described in the PDF (boundary tests, a speedup comparison across the team's devices, and a fault-injection test).

### What the 2-page technical report needs

- Hardware specification of every physical device used in testing (CPU, core count, RAM, OS).
- A speedup chart comparing 1 device against 2, 3, and N physical devices (from the cluster stress runs, not just the local single-machine benchmark).
- An analysis of how chunk size trades network/round-trip latency (small chunks → more requests) against straggler delay from a slow device holding a large chunk (large chunks → slower reassignment and uneven load).
- A written explanation of the fault-tolerance protocol (heartbeats, lease expiry, chunk reassignment with new ids, rejection of stale messages) and the global-cancellation protocol (FOUND validation, resultDecided CAS, ABORT broadcast, sub-1-second stop).

## 8. Final Checklist — PDF Requirement → Plan Section

| PDF requirement                                             | Covered by                                                              |
| ----------------------------------------------------------- | ----------------------------------------------------------------------- |
| Coordinator + Workers communicating over the network        | Section 3 — binary TCP protocol, message catalogue                      |
| Physical devices only, over LAN/Wi-Fi                       | Section 6, Weeks 2–4 — multi-device testing explicitly on real hardware |
| Parallel hashing using all physical cores                   | Section 5 — LocalExecutor sized to availableProcessors()                |
| Separate MessageDigest per thread (Requirement 1)           | Section 5 — called out as mandatory                                     |
| Measurable multi-core speedup on one machine first          | Section 6 Week 1; Section 7 benchmark procedure                         |
| Dynamic chunk distribution                                  | Section 4 — pull/lease model, chunk sizing formula                      |
| Workers joining mid-search                                  | Section 4 (chunk assignment) and Section 6 Week 2 acceptance criteria   |
| Fault tolerance — crash/disconnect recovery (Requirement 2) | Section 4 — heartbeats, lease expiry, reassignment with new chunk ids   |
| Global cancellation within 1 second (Requirement 3)         | Section 5 — FOUND validation, resultDecided CAS, ABORT broadcast        |
| Standard test vectors                                       | Section 7 correctness table                                             |
| Cluster stress test with crash + mid-run join               | Section 7 cluster stress test; Section 6 Week 4                         |
| Live demo on physical devices                               | Section 6 Week 4                                                        |
| 2-page report contents                                      | Section 7, final subsection                                             |
| JDK-only, no unnecessary frameworks                         | Sections 3–5 — plain sockets, ExecutorService, no JSON/DB/web sockets   |