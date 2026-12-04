package common;

/**
 * All message types in the binary protocol. Written as the first byte of
 * every framed message.
 */
public enum MessageType {
    REGISTER(1),
    REGISTER_ACK(2),
    CHUNK_REQUEST(3),
    CHUNK_ASSIGN(4),
    NO_WORK(5),
    HEARTBEAT(6),
    CHUNK_DONE(7),
    FOUND(8),
    ABORT(9),
    FINISHED(10),
    BYE(11);

    private final int code;

    MessageType(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static MessageType fromCode(int code) {
        for (MessageType t : values()) {
            if (t.code == code) return t;
        }
        return null;
    }
}
