package coordinator;

import common.Constants;
import common.Message;
import common.Protocol;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Handles one worker connection. A reader thread takes messages and routes
 * them; a sender thread is the only writer, so writes never interleave.
 * When the connection dies, cleanup runs exactly once.
 */
public final class ConnectionHandler implements Runnable {

    private final Socket socket;
    private final WorkerRegistry registry;
    private final ChunkManager chunks;
    private final ResultManager results;
    private final CoordinatorState state;
    private final Broadcaster broadcaster;

    private final BlockingQueue<Message> outbox = new LinkedBlockingQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile String workerId;
    /** The registration this connection made; stale after a remove with a newer one. */
    private volatile WorkerInfo myInfo;

    public ConnectionHandler(Socket socket, WorkerRegistry registry,
                             ChunkManager chunks, ResultManager results,
                             CoordinatorState state, Broadcaster broadcaster) {
        this.socket = socket;
        this.registry = registry;
        this.chunks = chunks;
        this.results = results;
        this.state = state;
        this.broadcaster = broadcaster;
    }

    @Override
    public void run() {
        Thread sender = new Thread(this::senderLoop, "conn-sender-" + socket.getLocalPort());
        sender.setDaemon(true);
        sender.start();
        receiverLoop();
    }

    /** Queue a message to send (thread-safe). */
    public void send(Message msg) {
        if (!closed.get()) outbox.offer(msg);
    }

    public String workerId() {
        return workerId;
    }

    // The only writer to this socket.

    private void senderLoop() {
        DataOutputStream out;
        try {
            out = new DataOutputStream(socket.getOutputStream());
        } catch (IOException e) {
            cleanup("sender-open", e);
            return;
        }
        try {
            while (!closed.get()) {
                Message msg = outbox.poll(500, TimeUnit.MILLISECONDS);
                if (msg == null) continue;
                Protocol.write(out, msg);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            cleanup("sender", e);
        } finally {
            cleanup("sender-end", null);
        }
    }

    // The reader: takes each message and routes it.

    private void receiverLoop() {
        DataInputStream in;
        try {
            in = new DataInputStream(socket.getInputStream());
        } catch (IOException e) {
            cleanup("receiver-open", e);
            return;
        }
        try {
            while (!closed.get()) {
                Message msg = Protocol.read(in);
                if (dispatch(msg)) break; // BYE or terminal — stop reading
            }
        } catch (IOException e) {
            cleanup("receiver", e);
        } finally {
            cleanup("receiver-end", null);
        }
    }

    /** Route one message. Returns true when the connection is done. */
    private boolean dispatch(Message msg) {
        switch (msg.type) {
            case REGISTER: {
                expectNoWorker("REGISTER");
                String hostname = (String) msg.fields[0];
                int cores = (Integer) msg.fields[1];
                InetSocketAddress addr = (InetSocketAddress) socket.getRemoteSocketAddress();
                workerId = registry.register(hostname, addr.getAddress().getHostAddress(), cores);
                myInfo = registry.get(workerId);
                myInfo.socket = socket;
                myInfo.outbox = outbox;
                send(Message.registerAck(workerId, Constants.TARGET_HEX,
                        Constants.CHARSET, Constants.PASSWORD_LENGTH));
                return false;
            }
            case CHUNK_REQUEST: {
                expectWorker("CHUNK_REQUEST", (String) msg.fields[0]);
                long rate = (Long) msg.fields[1];
                WorkerInfo i = myInfo;
                if (rate > 0) i.measuredRate = rate;
                ChunkManager.RequestResult r = chunks.requestChunk(workerId);
                if (r instanceof ChunkManager.Assign a) {
                    send(Message.chunkAssign(a.chunkId(), a.start(), a.end()));
                } else if (r instanceof ChunkManager.NoWork) {
                    send(Message.noWork());
                } else {
                    send(Message.finished(state.foundCandidate() != null));
                }
                return false;
            }
            case HEARTBEAT: {
                expectWorker("HEARTBEAT", (String) msg.fields[0]);
                WorkerInfo i = myInfo;
                i.lastHeartbeatMs = System.currentTimeMillis();
                long chunkId = (Long) msg.fields[1];
                long hashesDone = (Long) msg.fields[2];
                long rate = (Long) msg.fields[3];
                if (rate > 0) i.measuredRate = rate;
                i.hashesDoneTotal = hashesDone;
                // Ignore the chunk part unless the worker still owns it;
                // the heartbeat itself still counts.
                ChunkManager.ChunkRecord rec = chunks.getChunk(chunkId);
                if (rec != null && rec.status == ChunkManager.ChunkStatus.ASSIGNED
                        && workerId.equals(rec.owner)) {
                    i.currentChunkId = chunkId;
                }
                return false;
            }
            case CHUNK_DONE: {
                expectWorker("CHUNK_DONE", (String) msg.fields[0]);
                long chunkId = (Long) msg.fields[1];
                chunks.markDone(workerId, chunkId); // stale/duplicate: silently ignored
                return false;
            }
            case FOUND: {
                expectWorker("FOUND", (String) msg.fields[0]);
                String candidate = (String) msg.fields[2];
                long chunkId = (Long) msg.fields[1];
                results.onFound(workerId, chunkId, candidate);
                return false;
            }
            case BYE: {
                String byeId = (String) msg.fields[0];
                System.out.println("[conn] " + byeId + " sent BYE (graceful disconnect)");
                return true;
            }
            default:
                System.err.println("[conn] unexpected message from worker before/without routing: " + msg.type);
                return false;
        }
    }

    private void expectNoWorker(String what) {
        if (workerId != null) {
            System.err.println("[conn] duplicate " + what + " ignored for " + workerId);
        }
    }

    private void expectWorker(String what, String claimedId) {
        if (workerId == null) {
            System.err.println("[conn] " + what + " before REGISTER, ignoring");
        } else if (!workerId.equals(claimedId)) {
            System.err.println("[conn] " + what + " names unknown id " + claimedId
                    + " on connection of " + workerId + ", ignoring");
        }
    }

    // Cleanup, run at most once.

    private void cleanup(String why, Throwable cause) {
        if (!closed.compareAndSet(false, true)) return;
        System.out.println("[conn] cleanup(" + why + ") worker=" + workerId
                + (cause != null ? " cause=" + cause : ""));
        // Only remove the registration if it's still this connection's. A device
        // that reconnected in the meantime owns a newer WorkerInfo; we keep that.
        if (workerId != null && myInfo != null) {
            chunks.handleDisconnect(workerId, myInfo);
            registry.remove(workerId, myInfo);
        }
        try {
            outbox.clear();
            socket.close();
        } catch (IOException ignored) {
        }
    }

    /** Close now, called by the monitor when a worker goes quiet. */
    public void forceClose() {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }
}
