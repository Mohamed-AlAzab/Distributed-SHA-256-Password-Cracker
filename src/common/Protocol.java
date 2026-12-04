package common;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Length-prefixed binary framing over plain TCP, built only with the JDK.
 *
 * Frame format: [4-byte big-endian payload length][1-byte MessageType][fields].
 *
 * The sender serializes the type and fields into a byte buffer, then writes
 * the length followed by the buffer and flushes once. The receiver reads the
 * length first, rejects an implausible value, allocates the buffer, and calls
 * readFully() for the exact number of bytes. Unknown message types or
 * malformed bodies are reported as IOException with a descriptive message,
 * never as a crash of the connection thread.
 */
public final class Protocol {

    /** Reject any frame larger than this to catch garbage on the wire. */
    private static final int MAX_FRAME_SIZE = 1 << 20; // 1 MiB

    private Protocol() {}

    /** Serialize a Message into a self-delimited frame and write it. */
    public static void write(DataOutputStream out, Message msg) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream(64);
        DataOutputStream bo = new DataOutputStream(body);
        bo.writeByte(msg.type.code());
        writeFields(bo, msg.type, msg.fields);
        bo.flush();

        byte[] payload = body.toByteArray();
        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
    }

    /**
     * Read one framed message.
     *
     * @throws IOException on EOF, truncated read, implausible length,
     *                     unknown message type, or malformed fields.
     */
    public static Message read(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) throw new IOException("Negative frame length: " + len);
        if (len > MAX_FRAME_SIZE) throw new IOException("Implausible frame length: " + len);

        byte[] payload = new byte[len];
        in.readFully(payload);

        DataInputStream di = new DataInputStream(new ByteArrayInputStream(payload));
        int typeCode = di.read();
        if (typeCode < 0) throw new IOException("Truncated frame: missing message type");
        MessageType type = MessageType.fromCode(typeCode);
        if (type == null) throw new IOException("Unknown message type code: " + typeCode);

        return parse(type, di);
    }

    /** Decode fields for a known type. Throws on any count/type mismatch. */
    private static Message parse(MessageType type, DataInputStream di) throws IOException {
        switch (type) {
            case REGISTER:
                return Message.register(readUtf(di), di.readInt());
            case REGISTER_ACK:
                return Message.registerAck(readUtf(di), readUtf(di), readUtf(di), di.readInt());
            case CHUNK_REQUEST:
                return Message.chunkRequest(readUtf(di), di.readLong());
            case CHUNK_ASSIGN:
                return Message.chunkAssign(di.readLong(), di.readLong(), di.readLong());
            case NO_WORK:
                return Message.noWork();
            case HEARTBEAT:
                return Message.heartbeat(readUtf(di), di.readLong(), di.readLong(), di.readLong());
            case CHUNK_DONE:
                return Message.chunkDone(readUtf(di), di.readLong());
            case FOUND:
                return Message.found(readUtf(di), di.readLong(), readUtf(di));
            case ABORT:
                return Message.abort(readUtf(di), readUtf(di));
            case FINISHED:
                int flag = di.read();
                if (flag < 0) throw new IOException("Truncated FINISHED frame");
                return Message.finished(flag != 0);
            case BYE:
                return Message.bye(readUtf(di));
            default:
                throw new IOException("Type not routable: " + type);
        }
    }

    private static void writeFields(DataOutputStream bo, MessageType type, Object[] f) throws IOException {
        switch (type) {
            case REGISTER:
                bo.writeUTF((String) f[0]);
                bo.writeInt((Integer) f[1]);
                break;
            case REGISTER_ACK:
                bo.writeUTF((String) f[0]);
                bo.writeUTF((String) f[1]);
                bo.writeUTF((String) f[2]);
                bo.writeInt((Integer) f[3]);
                break;
            case CHUNK_REQUEST:
                bo.writeUTF((String) f[0]);
                bo.writeLong((Long) f[1]);
                break;
            case CHUNK_ASSIGN:
                bo.writeLong((Long) f[0]);
                bo.writeLong((Long) f[1]);
                bo.writeLong((Long) f[2]);
                break;
            case NO_WORK:
                break;
            case HEARTBEAT:
                bo.writeUTF((String) f[0]);
                bo.writeLong((Long) f[1]);
                bo.writeLong((Long) f[2]);
                bo.writeLong((Long) f[3]);
                break;
            case CHUNK_DONE:
                bo.writeUTF((String) f[0]);
                bo.writeLong((Long) f[1]);
                break;
            case FOUND:
                bo.writeUTF((String) f[0]);
                bo.writeLong((Long) f[1]);
                bo.writeUTF((String) f[2]);
                break;
            case ABORT:
                bo.writeUTF((String) f[0]);
                bo.writeUTF((String) f[1]);
                break;
            case FINISHED:
                bo.writeByte(Boolean.TRUE.equals(f[0]) ? 1 : 0);
                break;
            case BYE:
                bo.writeUTF((String) f[0]);
                break;
            default:
                throw new IOException("Type not serializable: " + type);
        }
    }

    private static String readUtf(DataInputStream di) throws IOException {
        return di.readUTF();
    }
}
