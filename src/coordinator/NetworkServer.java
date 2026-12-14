package coordinator;

import common.Constants;
import common.Message;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;

/** Accepts worker connections; each one gets its own handler thread. */
public final class NetworkServer {

    private final WorkerRegistry registry;
    private final ChunkManager chunks;
    private final ResultManager results;
    private final CoordinatorState state;
    private final Broadcaster broadcaster;

    private volatile ServerSocket serverSocket;
    private volatile boolean running = true;

    public NetworkServer(WorkerRegistry registry, ChunkManager chunks,
                         ResultManager results,
                         CoordinatorState state, Broadcaster broadcaster) {
        this.registry = registry;
        this.chunks = chunks;
        this.results = results;
        this.state = state;
        this.broadcaster = broadcaster;
    }

    /** Listen and accept on the calling thread. */
    public void startAndAccept() throws IOException {
        ServerSocket ss = new ServerSocket();
        ss.setReuseAddress(true);
        ss.bind(new InetSocketAddress(Constants.WORKER_PORT));
        serverSocket = ss;
        System.out.println("[server] listening on port " + Constants.WORKER_PORT);
        try {
            System.out.println("[server] start a worker with: "
                    + "java worker.WorkerMain " + InetAddress.getLocalHost().getHostAddress()
                    + " " + Constants.WORKER_PORT);
        } catch (UnknownHostException ignored) {
        }
        while (running) {
            Socket socket = serverSocket.accept();
            if (!running) {
                try { socket.close(); } catch (IOException ignored) { }
                break;
            }
            socket.setTcpNoDelay(true);
            System.out.println("[server] connection from " + socket.getRemoteSocketAddress());
            ConnectionHandler handler = new ConnectionHandler(
                    socket, registry, chunks, results, state, broadcaster);
            Thread t = new Thread(handler, "conn-" + socket.getRemoteSocketAddress());
            t.setDaemon(true);
            t.start();
        }
    }

    /** Send the final FINISHED to anyone still connected. */
    public void broadcastFinished(boolean found) {
        broadcaster.broadcast(Message.finished(found));
    }

    public void stop() {
        running = false;
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }
    }
}
