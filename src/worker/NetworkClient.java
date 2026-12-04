package worker;

import common.Message;
import common.Protocol;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One TCP connection from a Worker to the Coordinator.
 *
 * Mirrors the Coordinator's ConnectionHandler model: ONE dedicated sender
 * thread drains a BlockingQueue<Message> (exactly one writer per socket, so
 * writes can never interleave), and ONE receiver thread reads framed messages
 * and hands each to a MessageDispatcher. A shared AtomicBoolean 'closed'
 * guarantees the socket is closed and cleanup runs exactly once, whichever
 * thread (sender, receiver, or an external close) discovers the death first.
 *
 * This class never hashes; the hashing side lives in LocalExecutor/HashTask
 * and is orchestrated by WorkerMain.
 */
public final class NetworkClient {

    /** Receives every inbound message; returning true stops the receiver loop. */
    public interface MessageDispatcher {
        boolean onMessage(Message msg);

        /** Invoked exactly once when the connection closes (either direction). */
        default void onDisconnect() {
        }
    }

    private final Socket socket;
    private final DataInputStream input;
    private final DataOutputStream output;

    private final BlockingQueue<Message> outbox = new LinkedBlockingQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    /** Set by the receiver on an I/O failure; inspected for clean-shutdown decisions. */
    private final AtomicReference<Throwable> failure = new AtomicReference<>(null);

    private MessageDispatcher dispatcher;
    private volatile Thread senderThread;
    private volatile Thread receiverThread;

    private NetworkClient(Socket socket) throws IOException {
        this.socket = socket;
        this.input = new DataInputStream(socket.getInputStream());
        this.output = new DataOutputStream(socket.getOutputStream());
        this.socket.setTcpNoDelay(true);
    }

    /** Connect to the Coordinator at host:port with a bounded timeout. */
    public static NetworkClient connect(String host, int port, int timeoutMs) throws IOException {
        Socket sock = new Socket();
        try {
            sock.connect(new InetSocketAddress(host, port), timeoutMs);
            NetworkClient client = new NetworkClient(sock);
            sock.setSoTimeout(30_000); // idle-read guard; Protocol.read blocks on readInt
            return client;
        } catch (IOException e) {
            try { sock.close(); } catch (IOException ignored) { }
            throw e;
        }
    }

    public void setDispatcher(MessageDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    /** Enqueue an outbound message. The single sender thread performs the write. */
    public void send(Message msg) {
        if (!closed.get()) outbox.offer(msg);
    }

    /** Start the single-writer sender thread. */
    public void startSender() {
        senderThread = new Thread(this::senderLoop, "worker-sender");
        senderThread.setDaemon(true);
        senderThread.start();
    }

    /** Start the single-reader receiver thread. */
    public void startReceiver() {
        receiverThread = new Thread(this::receiverLoop, "worker-receiver");
        receiverThread.setDaemon(true);
        receiverThread.start();
    }

    // ------------------------------------------------------------------
    // Sender: the single writer to this socket
    // ------------------------------------------------------------------

    private void senderLoop() {
        try {
            while (!closed.get()) {
                Message msg = outbox.poll(500, TimeUnit.MILLISECONDS);
                if (msg == null) continue;
                Protocol.write(output, msg);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            socketDead(e);
        } finally {
            cleanup("sender");
        }
    }

    // ------------------------------------------------------------------
    // Receiver: single reader, hands each message to the dispatcher
    // ------------------------------------------------------------------

    private void receiverLoop() {
        try {
            while (!closed.get()) {
                Message msg = Protocol.read(input);
                MessageDispatcher d = dispatcher;
                if (d == null) continue;
                if (d.onMessage(msg)) break; // terminal (FINISHED) — stop reading
            }
        } catch (IOException e) {
            socketDead(e);
        } finally {
            cleanup("receiver");
        }
    }

    /** Record an I/O failure and force-close so the worker can shut down. */
    private void socketDead(Throwable cause) {
        failure.compareAndSet(null, cause);
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    public boolean isClosed() {
        return closed.get();
    }

    public Throwable failureCause() {
        return failure.get();
    }

    /**
     * Block until the connection is closed (terminal message, I/O failure,
     * or an explicit close), so WorkerMain can then perform its final cleanup.
     */
    public void awaitClose() {
        while (!closed.get()) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    // ------------------------------------------------------------------
    // Exactly-once cleanup
    // ------------------------------------------------------------------

    private void cleanup(String why) {
        if (!closed.compareAndSet(false, true)) return;
        Throwable cause = failure.get();
        System.out.println("[network] closed (" + why + ")"
                + (cause != null ? " cause=" + describe(cause) : ""));
        outbox.clear();
        try {
            socket.close();
        } catch (IOException ignored) {
        }
        if (dispatcher != null) {
            try {
                dispatcher.onDisconnect();
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static String describe(Throwable t) {
        if (t instanceof SocketException) return "disconnected";
        return String.valueOf(t);
    }
}
