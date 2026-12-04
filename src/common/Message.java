package common;

/**
 * A single protocol message: a type plus its fields.
 * Fields are stored as a fixed-order array of Object whose layout matches
 * the wire format defined in Protocol for each MessageType.
 */
public class Message {
    public final MessageType type;
    public final Object[] fields;

    private Message(MessageType type, Object... fields) {
        this.type = type;
        this.fields = fields;
    }

    // --- Factories matching the wire catalogue in implPlan section 3 ---

    /** Worker → Coordinator: hostname, cores */
    public static Message register(String hostname, int cores) {
        return new Message(MessageType.REGISTER, hostname, cores);
    }

    /** Coordinator → Worker: workerId, target (hex), charset, length */
    public static Message registerAck(String workerId, String target, String charset, int length) {
        return new Message(MessageType.REGISTER_ACK, workerId, target, charset, length);
    }

    /** Worker → Coordinator: workerId, measuredRate */
    public static Message chunkRequest(String workerId, long measuredRate) {
        return new Message(MessageType.CHUNK_REQUEST, workerId, measuredRate);
    }

    /** Coordinator → Worker: chunkId, start, end */
    public static Message chunkAssign(long chunkId, long start, long end) {
        return new Message(MessageType.CHUNK_ASSIGN, chunkId, start, end);
    }

    /** Coordinator → Worker: (no fields) */
    public static Message noWork() {
        return new Message(MessageType.NO_WORK);
    }

    /** Worker → Coordinator: workerId, chunkId, hashesDone, rate */
    public static Message heartbeat(String workerId, long chunkId, long hashesDone, long rate) {
        return new Message(MessageType.HEARTBEAT, workerId, chunkId, hashesDone, rate);
    }

    /** Worker → Coordinator: workerId, chunkId */
    public static Message chunkDone(String workerId, long chunkId) {
        return new Message(MessageType.CHUNK_DONE, workerId, chunkId);
    }

    /** Worker → Coordinator: workerId, chunkId, candidate */
    public static Message found(String workerId, long chunkId, String candidate) {
        return new Message(MessageType.FOUND, workerId, chunkId, candidate);
    }

    /** Coordinator → Worker: candidate, foundBy */
    public static Message abort(String candidate, String foundBy) {
        return new Message(MessageType.ABORT, candidate, foundBy);
    }

    /** Coordinator → Worker: found (boolean) */
    public static Message finished(boolean found) {
        return new Message(MessageType.FINISHED, found);
    }

    /** Worker → Coordinator: workerId */
    public static Message bye(String workerId) {
        return new Message(MessageType.BYE, workerId);
    }
}
