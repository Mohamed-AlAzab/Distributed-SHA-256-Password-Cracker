package common;

/** One protocol message: a type plus its fields, kept as a fixed-order array. */
public class Message {
    public final MessageType type;
    public final Object[] fields;

    private Message(MessageType type, Object... fields) {
        this.type = type;
        this.fields = fields;
    }

    // Factories for each message type

    public static Message register(String hostname, int cores) {
        return new Message(MessageType.REGISTER, hostname, cores);
    }

    public static Message registerAck(String workerId, String target, String charset, int length) {
        return new Message(MessageType.REGISTER_ACK, workerId, target, charset, length);
    }

    public static Message chunkRequest(String workerId, long measuredRate) {
        return new Message(MessageType.CHUNK_REQUEST, workerId, measuredRate);
    }

    public static Message chunkAssign(long chunkId, long start, long end) {
        return new Message(MessageType.CHUNK_ASSIGN, chunkId, start, end);
    }

    public static Message noWork() {
        return new Message(MessageType.NO_WORK);
    }

    public static Message heartbeat(String workerId, long chunkId, long hashesDone, long rate) {
        return new Message(MessageType.HEARTBEAT, workerId, chunkId, hashesDone, rate);
    }

    public static Message chunkDone(String workerId, long chunkId) {
        return new Message(MessageType.CHUNK_DONE, workerId, chunkId);
    }

    public static Message found(String workerId, long chunkId, String candidate) {
        return new Message(MessageType.FOUND, workerId, chunkId, candidate);
    }

    public static Message abort(String candidate, String foundBy) {
        return new Message(MessageType.ABORT, candidate, foundBy);
    }

    public static Message finished(boolean found) {
        return new Message(MessageType.FINISHED, found);
    }

    public static Message bye(String workerId) {
        return new Message(MessageType.BYE, workerId);
    }
}
