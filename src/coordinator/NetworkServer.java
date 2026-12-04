package coordinator;

import common.Configuration;
import common.Message;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;

/**
 * Opens a TCP ServerSocket and accepts Worker connections forever. Each
 * accepted socket gets its own ConnectionHandler running on its own thread,
 * so any number of Workers can be served simultaneously.
 */
public final class NetworkServer {

    private final int port;
    private final Configuration conf;
    private final WorkerRegistry registry;
    private final ChunkManager chunks;
    private final ResultManager results;
    private final CoordinatorState state;
    private final Broadcaster broadcaster;

    private volatile ServerSocket serverSocket;
    private volatile Thread acceptThread;
    private volatile boolean running = true;

    public NetworkServer(int port, Configuration conf, WorkerRegistry registry,
                         ChunkManager chunks, ResultManager results,
                         CoordinatorState state, Broadcaster broadcaster) {
        this.port = port;
        this.conf = conf;
        this.registry = registry;
        this.chunks = chunks;
        this.results = results;
        this.state = state;
        this.broadcaster = broadcaster;
    }

    /** Blocking: starts the accept loop on the caller thread. */
    public void startAndAccept() throws IOException {
        serverSocket = new ServerSocket(port);
        serverSocket.setReuseAddress(true);
        System.out.println("[server] listening on port " + port);
        while (running) {
            Socket socket = serverSocket.accept();
            if (!running) {
                try { socket.close(); } catch (IOException ignored) { }
                break;
            }
            socket.setTcpNoDelay(true);
            System.out.println("[server] connection from " + socket.getRemoteSocketAddress());
            ConnectionHandler handler = new ConnectionHandler(
                    socket, conf, registry, chunks, results, state, broadcaster);
            Thread t = new Thread(handler, "conn-" + socket.getRemoteSocketAddress());
            t.setDaemon(true);
            t.start();
        }
    }

    /** Broadcasts the terminal FINISHED to any worker that is still connected. */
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
