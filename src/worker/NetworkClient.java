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
 * One TCP connection to the coordinator: a sender thread (the only
 * writer), a receiver thread that passes messages to a dispatcher,
 * and cleanup that runs exactly once.
 */
public final class NetworkClient {

    /** Gets each message from the coordinator; return true to stop. */
    public interface MessageDispatcher {
        boolean onMessage(Message msg);

        /** Called once when the connection closes. */
        default void onDisconnect() {
        }
    }

    private final Socket socket;
    private final DataInputStream input;
    private final DataOutputStream output;

    private final BlockingQueue<Message> outbox = new LinkedBlockingQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    /** The I/O error, if the connection died. */
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    private MessageDispatcher dispatcher;
    private volatile Thread senderThread;
    private volatile Thread receiverThread;

    private NetworkClient(Socket socket) throws IOException {
        this.socket = socket;
        this.input = new DataInputStream(socket.getInputStream());
        this.output = new DataOutputStream(socket.getOutputStream());
        this.socket.setTcpNoDelay(true);
    }

    public static NetworkClient connect(String host, int port, int timeoutMs) throws IOException {
        Socket sock = new Socket();
        try {
            sock.connect(new InetSocketAddress(host, port), timeoutMs);
            NetworkClient client = new NetworkClient(sock);
            sock.setSoTimeout(30_000); // don't block forever on a dead link
            return client;
        } catch (IOException e) {
            try { sock.close(); } catch (IOException ignored) { }
            throw e;
        }
    }

    public void setDispatcher(MessageDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    /** Queue a message; the sender thread writes it. */
    public void send(Message msg) {
        if (!closed.get()) outbox.offer(msg);
    }

    public void startSender() {
        senderThread = new Thread(this::senderLoop, "worker-sender");
        senderThread.setDaemon(true);
        senderThread.start();
    }

    public void startReceiver() {
        receiverThread = new Thread(this::receiverLoop, "worker-receiver");
        receiverThread.setDaemon(true);
        receiverThread.start();
    }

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

    private void receiverLoop() {
        try {
            while (!closed.get()) {
                Message msg = Protocol.read(input);
                MessageDispatcher d = dispatcher;
                if (d == null) continue;
                if (d.onMessage(msg)) break;
            }
        } catch (IOException e) {
            socketDead(e);
        } finally {
            cleanup("receiver");
        }
    }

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

    /** Wait until the connection is fully closed. */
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

    /** Runs once, by whatever noticed the socket died. */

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
