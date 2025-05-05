package peersim.PULP.Message;

import peersim.GossipSub.SimpleEvent;
import java.math.BigInteger;

/**
 * Three verbs – IHAVE (push), IWANT (pull request), DATA (pull reply).
 * <p>Only the fields actually referenced by {@code PulpProtocol} are kept.</p>
 */
public class Message extends SimpleEvent {

    /* ---------- message kinds ---------- */
    public static final int MSG_IHAVE = 1;   // push advertisement
    public static final int MSG_IWANT = 2;   // pull request
    public static final int MSG_DATA  = 3;   // reply carrying data

    /* ---------- header ---------- */
    /** monotonically‑increasing local identifier */
    public long id;

    /** sender / receiver at application level (optional) */
    public BigInteger src, dest;

    /**
     * Over‑loaded header slot:
     * <ul>
     *   <li>For <strong>IHAVE</strong> it stores the remaining TTL.</li>
     *   <li>Unused for IWANT and DATA (set to&nbsp;0).</li>
     * </ul>
     */
    public long typeID;

    /* ---------- payload ---------- */
    /** the message body (may be {@code long[]} trading‑window, {@code byte[]} data, etc.) */
    public Object body;

    /* ---------- id generator ---------- */
    private static long ID_GEN = 0;

    /* ------------------------------------------------------------------ */
    /** No‑arg ctor creates an empty DATA message (rarely used). */
    public Message() { this(MSG_DATA, null, 0); }

    /** Two‑arg convenience ctor (TTL default = 0). */
    public Message(int msgType, Object body) { this(msgType, body, 0); }

    /**
     * Main ctor used by {@code PulpProtocol}.
     *
     * @param msgType one of {@link #MSG_IHAVE}, {@link #MSG_IWANT}, {@link #MSG_DATA}
     * @param body    payload (may be {@code null})
     * @param typeID  TTL (IHAVE) or <code>0</code> otherwise
     */
    public Message(int msgType, Object body, long typeID) {
        super(msgType);          // SimpleEvent stores the 'type' integer
        this.id     = ID_GEN++;
        this.body   = body;
        this.typeID = typeID;
    }

    /* ------------------------------------------------------------------ */
    /** Shallow copy used when the protocol needs to resend the same content. */
    public Message copy() {
        Message m   = new Message(this.type, this.body, this.typeID);
        m.id        = this.id;
        m.src       = this.src;
        m.dest      = this.dest;
        return m;
    }

    @Override
    public String toString() {
        return "Message{id=" + id +
                ", kind=" + kindToString(type) +
                ", ttl/typeID=" + typeID + '}';
    }

    /* helper for logs --------------------------------------------------- */
    private static String kindToString(int k) {
        switch (k) {
            case MSG_IHAVE: return "IHAVE";
            case MSG_IWANT: return "IWANT";
            case MSG_DATA : return "DATA";
            default       : return "UNKNOWN(" + k + ')';
        }
    }
}
