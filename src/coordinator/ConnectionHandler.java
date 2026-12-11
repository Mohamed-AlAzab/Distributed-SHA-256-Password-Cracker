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
 * Handles one worker connection. One thread reads messages and routes them;
 * another drains an outbound queue, so there is exactly one writer per
 * socket and writes can never interleave. When the connection dies, the
 * 'closed' flag makes sure the cleanup (close, registry, chunk hand-back)
 * runs exactly once no matter which thread noticed first.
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

    /** Enqueue an outbound message (thread-safe; the sender thread is the only writer). */
    public void send(Message msg) {
        if (!closed.get()) outbox.offer(msg);
    }

    public String workerId() {
        return workerId;
    }

    // The single writer to this socket.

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

    // The single reader: takes each message and routes it.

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

    /** @return true once the connection should stop reading. */
    private boolean dispatch(Message msg) {
        switch (msg.type) {
            case REGISTER: {
                expectNoWorker("REGISTER");
                String hostname = (String) msg.fields[0];
                int cores = (Integer) msg.fields[1];
                InetSocketAddress addr = (InetSocketAddress) socket.getRemoteSocketAddress();
                workerId = registry.register(hostname, addr.getAddress().getHostAddress(), cores);
                WorkerInfo info = registry.get(workerId);
                info.socket = socket;
                info.outbox = outbox;
                send(Message.registerAck(workerId, Constants.TARGET_HEX,
                        Constants.CHARSET, Constants.PASSWORD_LENGTH));
                return false;
            }
            case CHUNK_REQUEST: {
                expectWorker("CHUNK_REQUEST", (String) msg.fields[0]);
                long rate = (Long) msg.fields[1];
                WorkerInfo i = requireInfo(workerId);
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
                WorkerInfo i = requireInfo(workerId);
                i.lastHeartbeatMs = System.currentTimeMillis();
                long chunkId = (Long) msg.fields[1];
                long hashesDone = (Long) msg.fields[2];
                long rate = (Long) msg.fields[3];
                if (rate > 0) i.measuredRate = rate;
                i.hashesDoneTotal = hashesDone;
                // If the heartbeat names a chunk that is no longer this
                // worker's, just ignore the chunk part — keep the liveness.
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

    private WorkerInfo requireInfo(String id) {
        WorkerInfo i = registry.get(id);
        if (i == null) throw new IllegalStateException("unregistered worker " + id);
        return i;
    }

    // Cleanup, run at most once (the 'closed' flag decides).

    private void cleanup(String why, Throwable cause) {
        if (!closed.compareAndSet(false, true)) return;
        System.out.println("[conn] cleanup(" + why + ") worker=" + workerId
                + (cause != null ? " cause=" + cause : ""));
        if (workerId != null) {
            chunks.handleDisconnect(workerId);
            registry.remove(workerId);
        }
        try {
            outbox.clear();
            socket.close();
        } catch (IOException ignored) {
        }
    }

    /** Called by the monitor when heartbeats stop: force the close. */
    public void forceClose() {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }
}
