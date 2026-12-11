package worker;

import common.Constants;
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
 * Connects to the coordinator, registers, then asks for work in a loop:
 * each assigned chunk gets hashed by the local pool, a match is reported
 * once, finished chunks are acknowledged. On NO_WORK it waits a bit and
 * asks again; on FINISHED or ABORT it shuts itself down.
 */
public final class WorkerMain {

    private static final long NO_WORK_RETRY_MS = 500;
    private static final long CONNECT_TIMEOUT_MS = 5_000;

    // Where the coordinator is, when nothing else is given on the command
    // line or as system properties.
    private static final String DEFAULT_COORDINATOR_HOST = "192.168.0.176";

    /**
     * Where the coordinator is, resolved without touching any source code:
     *
     *   1. command line:  java worker.WorkerMain [host] [port]
     *   2. system properties: -Dcoordinator.host=... -Dcoordinator.port=...
     *   3. the defaults:  192.168.0.176 : Constants.WORKER_PORT (9000)
     */
    public static String resolveHost(String[] args) {
        if (args.length >= 1 && !args[0].isBlank()) return args[0].trim();
        String prop = System.getProperty("coordinator.host");
        if (prop != null && !prop.isBlank()) return prop.trim();
        return DEFAULT_COORDINATOR_HOST;
    }

    public static int resolvePort(String[] args) {
        if (args.length >= 2 && !args[1].isBlank()) {
            try {
                int p = Integer.parseInt(args[1].trim());
                if (p < 1 || p > 65535) {
                    System.err.println("Invalid coordinator port: " + args[1].trim()
                            + " (must be 1-65535)");
                    throw new IllegalArgumentException("invalid port");
                }
                return p;
            } catch (NumberFormatException e) {
                System.err.println("Invalid coordinator port: " + args[1].trim()
                        + " (not a number)");
                throw new IllegalArgumentException("invalid port", e);
            }
        }
        String prop = System.getProperty("coordinator.port");
        if (prop != null && !prop.isBlank()) {
            try {
                int p = Integer.parseInt(prop.trim());
                if (p < 1 || p > 65535) {
                    System.err.println("Invalid -Dcoordinator.port: " + prop
                            + " (must be 1-65535)");
                    throw new IllegalArgumentException("invalid port");
                }
                return p;
            } catch (NumberFormatException e) {
                System.err.println("Invalid -Dcoordinator.port: " + prop
                        + " (not a number)");
                throw new IllegalArgumentException("invalid port", e);
            }
        }
        return Constants.WORKER_PORT;
    }

    private record Endpoint(String host, int port) {}

    /** Resolves host/port from args or system properties, or exits. */
    private static Endpoint endpointOrExit(String[] args) {
        try {
            return new Endpoint(resolveHost(args), resolvePort(args));
        } catch (IllegalArgumentException e) {
            System.err.println("Usage: java worker.WorkerMain [host] [port]\n"
                    + "   or: java -Dcoordinator.host=HOST -Dcoordinator.port=PORT worker.WorkerMain");
            System.exit(2);
            // System.exit never returns, but keep the compiler happy:
            throw e;
        }
    }

    public static void main(String[] args) {
        Endpoint ep = endpointOrExit(args);
        WorkerMain worker = new WorkerMain();
        int exitCode = worker.run(ep.host(), ep.port());
        System.exit(exitCode);
    }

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

    /** The coordinator's answer to the last CHUNK_REQUEST. */
    private volatile Message nextChunkMsg = null;
    /** Completed when the REGISTER_ACK arrives; must exist before REGISTER is sent. */
    private volatile CompletableFuture<String> pendingAck = null;

    private final AtomicLong totalHashed = new AtomicLong(0);
    private final long startedAtMs = System.currentTimeMillis();
    private volatile long currentChunkId = -1;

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

        // Start the receiver, create the ACK future, only then send
        // REGISTER — the ACK may be in flight before the send returns.
        client.setDispatcher(new CoordinatorDispatcher());
        client.startSender();
        client.startReceiver();
        String hostname = hostname();
        pendingAck = new CompletableFuture<>();
        client.send(Message.register(hostname, Runtime.getRuntime().availableProcessors()));
        System.out.println("[worker] REGISTER sent (hostname=" + hostname + ")");

        // Wait for the ACK, up to 10 s.
        CompletableFuture<String> ack = pendingAck;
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

        heartbeats = new HeartbeatScheduler(workerId, client,
                this::measuredRate, totalHashed::get, () -> currentChunkId);
        heartbeats.start();

        // Ask for work, wait for the answer, do the chunk, repeat.
        while (!finished.get() && !aborted.get() && !client.isClosed()) {
            client.send(Message.chunkRequest(workerId, measuredRate()));
            while (nextChunkMsg == null && !finished.get() && !aborted.get() && !client.isClosed()) {
                sleep(QuietSleepMs());
            }
            Message response = nextChunkMsg;
            nextChunkMsg = null;
            if (response == null) continue;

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
        }

        return finishCleanly();
    }

    private static final int QuietSleepMs() { return 25; }

    private void workChunk(long chunkId, long start, long end) {
        currentChunkId = chunkId;
        CancellationManager cancellation =
                local.execute(start, end, charset, passwordLength, target);
        totalHashed.addAndGet(cancellation.totalHashes());
        String found = cancellation.result();

        if (aborted.get()) {
            System.out.println("[worker] chunk #" + chunkId + " stopped by ABORT (" + abortInfo + ")");
            // May be only half done; the coordinator will hand the range out again.
            return;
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
                    return true;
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

    private int finishCleanly() {
        shutDown("done");
        return 0;
    }

    private void shutDown(String why) {
        // Small pause so the sender thread can flush anything still queued.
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
