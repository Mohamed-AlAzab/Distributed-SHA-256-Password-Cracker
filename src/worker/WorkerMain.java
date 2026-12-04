package worker;

import common.Keyspace;
import common.Message;
import common.MessageType;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Entry point of the Worker process.
 *
 * Startup sequence (implplan section 2 / task list):
 *   1. connect to the Coordinator (manual input: host, port),
 *   2. send REGISTER(hostname, cores), wait for REGISTER_ACK,
 *   3. start the NetworkClient sender + receiver and the
 *      HeartbeatScheduler (independent 1 s tick),
 *   4. work loop: CHUNK_REQUEST -> {CHUNK_ASSIGN | NO_WORK | FINISHED}:
 *        - CHUNK_ASSIGN: LocalExecutor runs the chunk on the local pool,
 *          a match goes through ResultReporter (at most one FOUND),
 *          an uneventful completion goes through CHUNK_DONE;
 *        - NO_WORK: sleep ~500 ms and ask again (not an exit condition);
 *        - FINISHED / ABORT: stop the pool, send BYE, close the socket,
 *          and exit cleanly (well inside the 1-second stop budget).
 *
 * The networking code never hashes; all hashing lives in
 * LocalExecutor/HashTask, which this class only schedules and waits on.
 */
public final class WorkerMain {

    private static final long NO_WORK_RETRY_MS = 500;
    private static final long CONNECT_TIMEOUT_MS = 5_000;

    // ------------------------------------------------------------------
    // Manual input — edit these values before running the worker.
    // (Same "just edit the value" approach used for the Coordinator.)
    // ------------------------------------------------------------------
    private static final String COORDINATOR_HOST = "192.168.0.176 "; // change to the Coordinator's IP/hostname
    private static final int COORDINATOR_PORT = 9000;           // must match the Coordinator's --port

    public static void main(String[] args) {
        WorkerMain worker = new WorkerMain();
        int exitCode = worker.run(COORDINATOR_HOST, COORDINATOR_PORT);
        System.exit(exitCode);
    }

    // ------------------------------------------------------------------
    // Worker state
    // ------------------------------------------------------------------

    private NetworkClient client;
    private LocalExecutor local;
    private HeartbeatScheduler heartbeats;
    private ResultReporter reporter;

    private volatile String workerId = null;
    private volatile String targetHex = null;
    private volatile String charset = null;
    private volatile int passwordLength = 0;
    private volatile byte[] target = null;

    private final AtomicBoolean finished = new AtomicBoolean(false);
    private final AtomicBoolean aborted = new AtomicBoolean(false);
    private volatile String abortInfo = null;

    /** Response slot for the work loop: the message that answered the last CHUNK_REQUEST. */
    private volatile Message nextChunkMsg = null;
    /** Completion slot for the registration handshake (set before REGISTER is sent). */
    private volatile CompletableFuture<String> pendingAck = null;

    private final AtomicLong totalHashed = new AtomicLong(0);
    private final long startedAtMs = System.currentTimeMillis();
    private volatile long currentChunkId = -1;

    // ------------------------------------------------------------------
    // Run
    // ------------------------------------------------------------------

    private int run(String host, int port) {
        System.out.println("=== Distributed SHA-256 Cracker — WORKER ===");
        System.out.println("[config] connecting to " + host + ":" + port
                + " (cores=" + Runtime.getRuntime().availableProcessors() + ")");
        local = new LocalExecutor();
        System.out.println("[config] local pool: " + local.threadCount() + " hash thread(s)");

        // 1. Connect.
        try {
            client = NetworkClient.connect(host, port, (int) CONNECT_TIMEOUT_MS);
        } catch (IOException e) {
            System.err.println("[network] cannot connect: " + e);
            local.shutdown();
            return 1;
        }

        // 2. Dispatcher + receiver first, then send REGISTER (the ACK arrives
        //    through the receiver even before the sender thread is needed to
        //    carry more traffic — but start the sender now anyway).
        client.setDispatcher(new CoordinatorDispatcher());
        client.startSender();
        client.startReceiver();
        String hostname = hostname();
        client.send(Message.register(hostname, Runtime.getRuntime().availableProcessors()));

        System.out.println("[worker] REGISTER sent (hostname=" + hostname + ")");

        // 3. Wait for REGISTER_ACK (bounded).
        CompletableFuture<String> ack = new CompletableFuture<>();
        pendingAck = ack;
        boolean gotAck = false;
        try {
            ack.get(10, TimeUnit.SECONDS);
            gotAck = true;
        } catch (Exception e) {
            System.err.println("[worker] no REGISTER_ACK within 10 s");
        }
        if (!gotAck) {
            System.err.println("[worker] registration failed — coordinator refused or unreachable");
            shutDown("registration-failed");
            return 1;
        }
        System.out.println("[worker] registered as " + workerId
                + " (target=" + targetHex + " charset=" + charset
                + " length=" + passwordLength + ")");
        reporter = new ResultReporter(workerId, client);

        // 4. Heartbeats (independent tick).
        heartbeats = new HeartbeatScheduler(workerId, client,
                this::measuredRate, totalHashed::get, () -> currentChunkId);
        heartbeats.start();

        // 5. Work loop.
        while (!finished.get() && !aborted.get() && !client.isClosed()) {
            client.send(Message.chunkRequest(workerId, measuredRate()));
            // Wait for the coordinator's answer (CHUNK_ASSIGN / NO_WORK / FINISHED)
            // without spinning hot.
            while (nextChunkMsg == null && !finished.get() && !aborted.get() && !client.isClosed()) {
                sleep(QuietSleepMs());
            }
            Message response = nextChunkMsg;
            nextChunkMsg = null;
            if (response == null) continue; // finished/aborted/closed — re-check loop condition

            if (response.type == MessageType.FINISHED) {
                System.out.println("[worker] FINISHED received (found=" + response.fields[0] + ")");
                finished.set(true);
                break;
            }
            if (response.type == MessageType.NO_WORK) {
                sleep(NO_WORK_RETRY_MS);
                continue;
            }
            if (response.type == MessageType.CHUNK_ASSIGN) {
                long chunkId = (Long) response.fields[0];
                long start = (Long) response.fields[1];
                long end = (Long) response.fields[2];
                System.out.println("[worker] chunk #" + chunkId + " [" + start + ", " + end + ")");
                workChunk(chunkId, start, end);
                continue;
            }
            // Anything else on this connection is protocol noise — ignore.
        }

        return finishCleanly();
    }

    private static final int QuietSleepMs() { return 25; }

    // ------------------------------------------------------------------
    // Chunk execution (blocking; called only by the work loop)
    // ------------------------------------------------------------------

    private void workChunk(long chunkId, long start, long end) {
        currentChunkId = chunkId;
        CancellationManager cancellation =
                local.execute(start, end, charset, passwordLength, target);
        totalHashed.addAndGet(cancellation.totalHashes());
        String found = cancellation.result();

        if (aborted.get()) {
            System.out.println("[worker] chunk #" + chunkId + " stopped by ABORT (" + abortInfo + ")");
            return; // range may be partly done: coordinator reassigns via its disconnect/lease path
        }
        if (found != null) {
            reporter.report(chunkId, found);
            System.out.println("[worker] match reported; awaiting coordinator response");
            return;
        }
        client.send(Message.chunkDone(workerId, chunkId));
        System.out.println("[worker] chunk #" + chunkId + " done (total="
                + totalHashed.get() + " rate=" + measuredRate() + "/s)");
        currentChunkId = -1;
    }

    // ------------------------------------------------------------------
    // Metrics
    // ------------------------------------------------------------------

    private long measuredRate() {
        long elapsedMs = System.currentTimeMillis() - startedAtMs;
        if (elapsedMs < 1_000) return 0; // no reliable sample yet
        return totalHashed.get() * 1000L / elapsedMs;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "worker-host";
        }
    }

    // ------------------------------------------------------------------
    // Inbound messages
    // ------------------------------------------------------------------

    private final class CoordinatorDispatcher implements NetworkClient.MessageDispatcher {

        public boolean onMessage(Message msg) {
            switch (msg.type) {
                case REGISTER_ACK: {
                    workerId = (String) msg.fields[0];
                    targetHex = (String) msg.fields[1];
                    charset = (String) msg.fields[2];
                    passwordLength = (Integer) msg.fields[3];
                    target = Keyspace.hexToBytes(targetHex);
                    CompletableFuture<String> f = pendingAck;
                    if (f != null) f.complete(workerId);
                    return false;
                }
                case FINISHED:
                    finished.set(true);
                    nextChunkMsg = msg;
                    return true; // terminal: stop reading
                case CHUNK_ASSIGN:
                case NO_WORK:
                    nextChunkMsg = msg;
                    return false;
                case ABORT: {
                    String candidate = (String) msg.fields[0];
                    String foundBy = (String) msg.fields[1];
                    if (aborted.compareAndSet(false, true)) {
                        abortInfo = candidate + " (by " + foundBy + ")";
                        System.out.println("[worker] ABORT: " + candidate + " found by " + foundBy
                                + " — stopping");
                        local.cancel();
                    }
                    return false;
                }
                default:
                    System.err.println("[worker] unexpected message: " + msg.type);
                    return false;
            }
        }

        @Override
        public void onDisconnect() {
            if (!aborted.get()) {
                System.err.println("[worker] connection lost — shutting down");
            }
            finished.set(true);
        }
    }

    // ------------------------------------------------------------------
    // Shutdown
    // ------------------------------------------------------------------

    /** Order: BYE (queued for the dedicated sender) -> stop heartbeats -> stop pool -> close. */
    private int finishCleanly() {
        shutDown("done");
        return 0;
    }

    private void shutDown(String why) {
        // Give the queued BYE (and any in-flight FOUND/CHUNK_DONE) a brief grace
        // window to be drained by the single sender thread before we tear down.
        sleep(50);
        if (heartbeats != null) heartbeats.stop();
        if (local != null) local.shutdown();
        if (client != null) {
            client.send(Message.bye(workerId != null ? workerId : ""));
            client.awaitClose();
        }
        System.out.println("[worker] === WORKER SHUT DOWN (" + why + ") ===" +
                (abortInfo != null ? " [aborted: " + abortInfo + "]" : ""));
    }
}
